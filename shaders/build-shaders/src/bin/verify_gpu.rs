//! Hardware `wgpu` GPU-vs-CPU parity and timing verifier for all 3 `rust-gpu` compute shaders.
//! Executes `band_vertex_gen_cs`, `decimate_buckets_cs`, and `heatmap_quantize_cs` on the
//! active GPU adapter and compares every output element against `trk_shaders` CPU kernels.

use std::time::Instant;

use bytemuck::{Pod, cast_slice};
use trk_shaders::{
    BAND_VERTEX_GEN_WGSL, BandBucketGpu, BandUniforms, COMPARE_DELTA_WGSL, CompareUniforms,
    DECIMATE_BUCKETS_WGSL, DecimateUniforms, FLAG_ALL_NAN, FLAG_HAS_NAN, FLAG_IS_SPIKE,
    HEATMAP_QUANTIZE_WGSL, HeatmapUniforms, MASK_DEAD, MASK_NAN, MASK_NORMAL,
    run_band_vertex_gen_cpu, run_compare_delta_cpu, run_decimate_cpu, run_heatmap_quantize_cpu,
};
use wgpu::util::DeviceExt;

fn readback<T: Pod + Clone>(
    device: &wgpu::Device,
    queue: &wgpu::Queue,
    src: &wgpu::Buffer,
    count: usize,
) -> Vec<T> {
    let byte_len = (count * std::mem::size_of::<T>()) as u64;
    let staging = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("staging_readback"),
        size: byte_len,
        usage: wgpu::BufferUsages::MAP_READ | wgpu::BufferUsages::COPY_DST,
        mapped_at_creation: false,
    });
    let mut enc = device.create_command_encoder(&wgpu::CommandEncoderDescriptor::default());
    enc.copy_buffer_to_buffer(src, 0, &staging, 0, byte_len);
    queue.submit(Some(enc.finish()));

    let slice = staging.slice(..);
    let (tx, rx) = std::sync::mpsc::channel();
    slice.map_async(wgpu::MapMode::Read, move |res| {
        let _ = tx.send(res);
    });
    let _ = device.poll(wgpu::PollType::wait_indefinitely());
    rx.recv().unwrap().unwrap();

    let data = slice.get_mapped_range().unwrap();
    let out: Vec<T> = cast_slice(&data).to_vec();
    drop(data);
    staging.unmap();
    out
}

fn run_all() {
    let instance = wgpu::Instance::default();
    let adapter = pollster::block_on(instance.request_adapter(&wgpu::RequestAdapterOptions {
        power_preference: wgpu::PowerPreference::HighPerformance,
        compatible_surface: None,
        force_fallback_adapter: false,
        ..Default::default()
    }))
    .expect("No GPU adapter found");

    let info = adapter.get_info();
    println!(
        "GPU Adapter: {} ({:?}, {:?})",
        info.name, info.device_type, info.backend
    );

    let (device, queue) = pollster::block_on(adapter.request_device(&wgpu::DeviceDescriptor {
        label: Some("trk_verify_gpu"),
        ..Default::default()
    }))
    .expect("Failed to open wgpu device");

    // -------------------------------------------------------------------------
    // 1. Test `decimate_buckets_cs`: 16,384 fine buckets -> 1,024 screen buckets
    // -------------------------------------------------------------------------
    let n_in = 16_384usize;
    let n_out = 1_024usize;
    let mut src_buckets = Vec::with_capacity(n_in);
    for i in 0..n_in {
        let is_nan = i % 1021 == 17;
        let is_spike = i == 7777 || i == 12345;
        let base = 1.8 + 0.4 * ((i as f32) * 0.01).sin();
        src_buckets.push(BandBucketGpu {
            x_rel: (i as f32) * 24.0,
            min_v: if is_nan { 0.0 } else { base - 0.15 },
            max_v: if is_nan {
                0.0
            } else if is_spike {
                42.75
            } else {
                base + 0.25
            },
            med_v: if is_nan { 0.0 } else { base },
            flags: if is_nan {
                FLAG_ALL_NAN | FLAG_HAS_NAN
            } else if is_spike {
                FLAG_IS_SPIKE
            } else {
                0
            },
            count: 24,
            nan_count: if is_nan { 24 } else { 0 },
            _pad: 0,
        });
    }
    let dec_u = DecimateUniforms {
        n_input: n_in as u32,
        n_output: n_out as u32,
        stride_min: 1,
        _pad0: 0,
        x_min: 0.0,
        x_span: (n_in as f32) * 24.0,
        spike_threshold: 10.0,
        _pad1: 0.0,
    };

    let t_cpu0 = Instant::now();
    let mut cpu_dec = vec![BandBucketGpu::default(); n_out];
    for _ in 0..100 {
        run_decimate_cpu(&dec_u, &src_buckets, &mut cpu_dec);
    }
    let cpu_dec_us = t_cpu0.elapsed().as_secs_f64() * 1e6 / 100.0;

    let dec_mod = device.create_shader_module(wgpu::ShaderModuleDescriptor {
        label: Some("decimate_buckets"),
        source: wgpu::ShaderSource::Wgsl(DECIMATE_BUCKETS_WGSL.into()),
    });
    let dec_pipe = device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor {
        label: Some("decimate_pipe"),
        layout: None,
        module: &dec_mod,
        entry_point: Some("decimate_buckets_cs"),
        compilation_options: Default::default(),
        cache: None,
    });
    let dec_u_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("dec_u"),
        contents: bytemuck::bytes_of(&dec_u),
        usage: wgpu::BufferUsages::UNIFORM,
    });
    let dec_src_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("dec_src"),
        contents: cast_slice(&src_buckets),
        usage: wgpu::BufferUsages::STORAGE,
    });
    let dec_dst_buf = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("dec_dst"),
        size: (n_out * std::mem::size_of::<BandBucketGpu>()) as u64,
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        mapped_at_creation: false,
    });
    let dec_bg = device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("dec_bg"),
        layout: &dec_pipe.get_bind_group_layout(0),
        entries: &[
            wgpu::BindGroupEntry { binding: 0, resource: dec_u_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 1, resource: dec_src_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 2, resource: dec_dst_buf.as_entire_binding() },
        ],
    });
    // Warmup + 100-dispatch GPU bench
    let t_gpu0 = Instant::now();
    for _ in 0..100 {
        let mut enc = device.create_command_encoder(&Default::default());
        {
            let mut pass = enc.begin_compute_pass(&Default::default());
            pass.set_pipeline(&dec_pipe);
            pass.set_bind_group(0, &dec_bg, &[]);
            pass.dispatch_workgroups((n_out as u32).div_ceil(64), 1, 1);
        }
        queue.submit(Some(enc.finish()));
    }
    let _ = device.poll(wgpu::PollType::wait_indefinitely());
    let gpu_dec_us = t_gpu0.elapsed().as_secs_f64() * 1e6 / 100.0;

    let gpu_dec: Vec<BandBucketGpu> = readback(&device, &queue, &dec_dst_buf, n_out);
    let mut max_dec_err = 0.0_f32;
    for (i, (g, c)) in gpu_dec.iter().zip(cpu_dec.iter()).enumerate() {
        assert_eq!(g.flags, c.flags, "decimate flags mismatch at {i}");
        assert_eq!(g.count, c.count, "decimate count mismatch at {i}");
        assert_eq!(g.nan_count, c.nan_count, "decimate nan_count mismatch at {i}");
        max_dec_err = max_dec_err
            .max((g.x_rel - c.x_rel).abs())
            .max((g.min_v - c.min_v).abs())
            .max((g.max_v - c.max_v).abs())
            .max((g.med_v - c.med_v).abs());
    }
    assert!(max_dec_err < 1e-3, "decimate float error too large: {max_dec_err}");
    println!(
        "[PASS] decimate_buckets_cs (16,384 -> 1,024): max_err={max_dec_err:.2e} | CPU={cpu_dec_us:.1}us | GPU={gpu_dec_us:.1}us"
    );

    // -------------------------------------------------------------------------
    // 2. Test `band_vertex_gen_cs`: 1,024 buckets -> 2,048 band verts + 1,024 line verts
    // -------------------------------------------------------------------------
    let band_u = BandUniforms {
        x_min: 0.0,
        x_span: (n_in as f32) * 24.0,
        y_min: 0.0,
        y_span: 45.0,
        n_buckets: n_out as u32,
        smooth_window: 5,
        mode_flags: 0,
        _pad: 0,
    };
    let mut cpu_band = vec![[0.0_f32; 4]; n_out * 2];
    let mut cpu_line = vec![[0.0_f32; 4]; n_out];
    let t_cpu1 = Instant::now();
    for _ in 0..100 {
        run_band_vertex_gen_cpu(&band_u, &cpu_dec, &mut cpu_band, &mut cpu_line);
    }
    let cpu_band_us = t_cpu1.elapsed().as_secs_f64() * 1e6 / 100.0;

    let band_mod = device.create_shader_module(wgpu::ShaderModuleDescriptor {
        label: Some("band_vertex_gen"),
        source: wgpu::ShaderSource::Wgsl(BAND_VERTEX_GEN_WGSL.into()),
    });
    let band_pipe = device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor {
        label: Some("band_pipe"),
        layout: None,
        module: &band_mod,
        entry_point: Some("band_vertex_gen_cs"),
        compilation_options: Default::default(),
        cache: None,
    });
    let band_u_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("band_u"),
        contents: bytemuck::bytes_of(&band_u),
        usage: wgpu::BufferUsages::UNIFORM,
    });
    let band_v_buf = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("band_verts"),
        size: (n_out * 2 * 16) as u64,
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        mapped_at_creation: false,
    });
    let line_v_buf = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("line_verts"),
        size: (n_out * 16) as u64,
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        mapped_at_creation: false,
    });
    let band_bg = device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("band_bg"),
        layout: &band_pipe.get_bind_group_layout(0),
        entries: &[
            wgpu::BindGroupEntry { binding: 0, resource: band_u_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 1, resource: dec_dst_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 2, resource: band_v_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 3, resource: line_v_buf.as_entire_binding() },
        ],
    });
    let t_gpu1 = Instant::now();
    for _ in 0..100 {
        let mut enc = device.create_command_encoder(&Default::default());
        {
            let mut pass = enc.begin_compute_pass(&Default::default());
            pass.set_pipeline(&band_pipe);
            pass.set_bind_group(0, &band_bg, &[]);
            pass.dispatch_workgroups((n_out as u32).div_ceil(64), 1, 1);
        }
        queue.submit(Some(enc.finish()));
    }
    let _ = device.poll(wgpu::PollType::wait_indefinitely());
    let gpu_band_us = t_gpu1.elapsed().as_secs_f64() * 1e6 / 100.0;

    let gpu_band: Vec<[f32; 4]> = readback(&device, &queue, &band_v_buf, n_out * 2);
    let gpu_line: Vec<[f32; 4]> = readback(&device, &queue, &line_v_buf, n_out);
    let mut max_v_err = 0.0_f32;
    for (g, c) in gpu_band.iter().zip(cpu_band.iter()) {
        for k in 0..4 {
            max_v_err = max_v_err.max((g[k] - c[k]).abs());
        }
    }
    for (g, c) in gpu_line.iter().zip(cpu_line.iter()) {
        for k in 0..4 {
            max_v_err = max_v_err.max((g[k] - c[k]).abs());
        }
    }
    assert!(max_v_err < 1e-4, "band_vertex_gen error too large: {max_v_err}");
    println!(
        "[PASS] band_vertex_gen_cs (1,024 buckets, smooth=5): max_err={max_v_err:.2e} | CPU={cpu_band_us:.1}us | GPU={gpu_band_us:.1}us"
    );

    // -------------------------------------------------------------------------
    // 3. Test `heatmap_quantize_cs`: 48 x 384 = 18,432 Marin MoE experts!
    // -------------------------------------------------------------------------
    let rows = 48usize;
    let cols = 384usize;
    let total = rows * cols;
    let mut vals = vec![0.0_f32; total];
    let mut masks = vec![MASK_NORMAL; total];
    for r in 0..rows {
        for c in 0..cols {
            let idx = r * cols + c;
            if r == 31 && c == 17 {
                masks[idx] = MASK_NAN;
            } else if c % 47 == 0 {
                masks[idx] = MASK_DEAD;
            } else {
                vals[idx] = ((r as f32 * 0.13 + c as f32 * 0.07).sin().abs()) * 4.5;
            }
        }
    }
    let hm_u = HeatmapUniforms {
        rows: rows as u32,
        cols: cols as u32,
        v_min: 0.0,
        v_max: 4.5,
        colormap: 0, // Inferno
        log_scale: 1,
        _pad0: 0,
        _pad1: 0,
    };
    let mut cpu_rgba = vec![0u32; total];
    let t_cpu2 = Instant::now();
    for _ in 0..100 {
        run_heatmap_quantize_cpu(&hm_u, &vals, &masks, &mut cpu_rgba);
    }
    let cpu_hm_us = t_cpu2.elapsed().as_secs_f64() * 1e6 / 100.0;

    let hm_mod = device.create_shader_module(wgpu::ShaderModuleDescriptor {
        label: Some("heatmap_quantize"),
        source: wgpu::ShaderSource::Wgsl(HEATMAP_QUANTIZE_WGSL.into()),
    });
    let hm_pipe = device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor {
        label: Some("hm_pipe"),
        layout: None,
        module: &hm_mod,
        entry_point: Some("heatmap_quantize_cs"),
        compilation_options: Default::default(),
        cache: None,
    });
    let hm_u_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("hm_u"),
        contents: bytemuck::bytes_of(&hm_u),
        usage: wgpu::BufferUsages::UNIFORM,
    });
    let hm_val_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("hm_vals"),
        contents: cast_slice(&vals),
        usage: wgpu::BufferUsages::STORAGE,
    });
    let hm_mask_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("hm_masks"),
        contents: cast_slice(&masks),
        usage: wgpu::BufferUsages::STORAGE,
    });
    let hm_out_buf = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("hm_out"),
        size: (total * 4) as u64,
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        mapped_at_creation: false,
    });
    let hm_bg = device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("hm_bg"),
        layout: &hm_pipe.get_bind_group_layout(0),
        entries: &[
            wgpu::BindGroupEntry { binding: 0, resource: hm_u_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 1, resource: hm_val_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 2, resource: hm_mask_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 3, resource: hm_out_buf.as_entire_binding() },
        ],
    });
    let t_gpu2 = Instant::now();
    for _ in 0..100 {
        let mut enc = device.create_command_encoder(&Default::default());
        {
            let mut pass = enc.begin_compute_pass(&Default::default());
            pass.set_pipeline(&hm_pipe);
            pass.set_bind_group(0, &hm_bg, &[]);
            pass.dispatch_workgroups((total as u32).div_ceil(64), 1, 1);
        }
        queue.submit(Some(enc.finish()));
    }
    let _ = device.poll(wgpu::PollType::wait_indefinitely());
    let gpu_hm_us = t_gpu2.elapsed().as_secs_f64() * 1e6 / 100.0;

    let gpu_rgba: Vec<u32> = readback(&device, &queue, &hm_out_buf, total);
    let mut max_chan_diff = 0u32;
    for (i, (&g, &c)) in gpu_rgba.iter().zip(cpu_rgba.iter()).enumerate() {
        for shift in [0, 8, 16, 24] {
            let gc = (g >> shift) & 0xFF;
            let cc = (c >> shift) & 0xFF;
            let diff = gc.abs_diff(cc);
            max_chan_diff = max_chan_diff.max(diff);
            assert!(
                diff <= 1,
                "heatmap RGBA mismatch at cell {i} channel {}: gpu={gc} cpu={cc}",
                shift / 8
            );
        }
    }
    println!(
        "[PASS] heatmap_quantize_cs (48x384=18,432 cells): max_rgba_diff={max_chan_diff}/255 | CPU={cpu_hm_us:.1}us | GPU={gpu_hm_us:.1}us"
    );

    // -------------------------------------------------------------------------
    // 4. Test `compare_delta_cs`: 16,384 aligned A vs B buckets -> delta strip verts
    // -------------------------------------------------------------------------
    let cmp_n = 16_384usize;
    let mut run_a = Vec::with_capacity(cmp_n);
    let mut run_b = Vec::with_capacity(cmp_n);
    for i in 0..cmp_n {
        let base = 1.85 - (i as f32) * 1e-5;
        let is_nan = i == 5000;
        run_a.push(BandBucketGpu {
            x_rel: i as f32,
            min_v: base - 0.02,
            max_v: base + 0.02,
            med_v: base,
            flags: if is_nan { FLAG_ALL_NAN } else { 0 },
            count: 4,
            nan_count: 0,
            _pad: 0,
        });
        run_b.push(BandBucketGpu {
            x_rel: i as f32,
            min_v: base - 0.08,
            max_v: base - 0.04,
            med_v: base - 0.06 * ((i as f32 / cmp_n as f32) - 0.25),
            flags: 0,
            count: 4,
            nan_count: 0,
            _pad: 0,
        });
    }
    let cmp_u = CompareUniforms {
        x_min: 0.0,
        x_span: cmp_n as f32,
        y_min: -0.1,
        y_span: 0.2,
        n_buckets: cmp_n as u32,
        goal_dir: -1,
        _pad0: 0,
        _pad1: 0,
    };
    let mut cpu_dfill = vec![[0.0_f32; 4]; cmp_n * 2];
    let mut cpu_dline = vec![[0.0_f32; 4]; cmp_n];
    let t_cpu3 = Instant::now();
    for _ in 0..100 {
        run_compare_delta_cpu(&cmp_u, &run_a, &run_b, &mut cpu_dfill, &mut cpu_dline);
    }
    let cpu_cmp_us = t_cpu3.elapsed().as_secs_f64() * 1e6 / 100.0;

    let cmp_mod = device.create_shader_module(wgpu::ShaderModuleDescriptor {
        label: Some("compare_delta"),
        source: wgpu::ShaderSource::Wgsl(COMPARE_DELTA_WGSL.into()),
    });
    let cmp_pipe = device.create_compute_pipeline(&wgpu::ComputePipelineDescriptor {
        label: Some("cmp_pipe"),
        layout: None,
        module: &cmp_mod,
        entry_point: Some("compare_delta_cs"),
        compilation_options: Default::default(),
        cache: None,
    });
    let cmp_u_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("cmp_u"),
        contents: bytemuck::bytes_of(&cmp_u),
        usage: wgpu::BufferUsages::UNIFORM,
    });
    let cmp_a_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("cmp_a"),
        contents: cast_slice(&run_a),
        usage: wgpu::BufferUsages::STORAGE,
    });
    let cmp_b_buf = device.create_buffer_init(&wgpu::util::BufferInitDescriptor {
        label: Some("cmp_b"),
        contents: cast_slice(&run_b),
        usage: wgpu::BufferUsages::STORAGE,
    });
    let cmp_fill_buf = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("cmp_fill"),
        size: (cmp_n * 2 * 16) as u64,
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        mapped_at_creation: false,
    });
    let cmp_line_buf = device.create_buffer(&wgpu::BufferDescriptor {
        label: Some("cmp_line"),
        size: (cmp_n * 16) as u64,
        usage: wgpu::BufferUsages::STORAGE | wgpu::BufferUsages::COPY_SRC,
        mapped_at_creation: false,
    });
    let cmp_bg = device.create_bind_group(&wgpu::BindGroupDescriptor {
        label: Some("cmp_bg"),
        layout: &cmp_pipe.get_bind_group_layout(0),
        entries: &[
            wgpu::BindGroupEntry { binding: 0, resource: cmp_u_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 1, resource: cmp_a_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 2, resource: cmp_b_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 3, resource: cmp_fill_buf.as_entire_binding() },
            wgpu::BindGroupEntry { binding: 4, resource: cmp_line_buf.as_entire_binding() },
        ],
    });
    let t_gpu3 = Instant::now();
    for _ in 0..100 {
        let mut enc = device.create_command_encoder(&Default::default());
        {
            let mut pass = enc.begin_compute_pass(&Default::default());
            pass.set_pipeline(&cmp_pipe);
            pass.set_bind_group(0, &cmp_bg, &[]);
            pass.dispatch_workgroups((cmp_n as u32).div_ceil(64), 1, 1);
        }
        queue.submit(Some(enc.finish()));
    }
    let _ = device.poll(wgpu::PollType::wait_indefinitely());
    let gpu_cmp_us = t_gpu3.elapsed().as_secs_f64() * 1e6 / 100.0;

    let gpu_dfill: Vec<[f32; 4]> = readback(&device, &queue, &cmp_fill_buf, cmp_n * 2);
    let gpu_dline: Vec<[f32; 4]> = readback(&device, &queue, &cmp_line_buf, cmp_n);
    let mut max_cmp_err = 0.0_f32;
    for (g, c) in gpu_dfill.iter().zip(cpu_dfill.iter()) {
        for k in 0..4 {
            max_cmp_err = max_cmp_err.max((g[k] - c[k]).abs());
        }
    }
    for (g, c) in gpu_dline.iter().zip(cpu_dline.iter()) {
        for k in 0..4 {
            max_cmp_err = max_cmp_err.max((g[k] - c[k]).abs());
        }
    }
    assert!(max_cmp_err < 1e-5, "compare_delta_cs error too large: {max_cmp_err}");
    println!(
        "[PASS] compare_delta_cs (16,384 buckets): max_err={max_cmp_err:.2e} | CPU={cpu_cmp_us:.1}us | GPU={gpu_cmp_us:.1}us"
    );
    println!("ALL 4 rust-gpu COMPUTE SHADERS VERIFIED ON REAL HARDWARE GPU!");
}

fn main() {
    run_all();
}
