use trk_viz_scene::{
    Link, Scene,
    compare::Delta,
    panels::{Row, Strip},
};
fn strip(width: i64, rows: &[(i64, f64)]) -> Strip {
    Strip {
        width,
        rows: rows
            .iter()
            .map(|&(bucket, median)| Row {
                bucket,
                min: median,
                max: median,
                median,
                count: 1,
                nan_count: 0,
                max_step: bucket,
                max_writer: 0,
            })
            .collect(),
        ..Default::default()
    }
}
#[test]
fn integer_control_and_deep_link() {
    let d = Delta::new(&strip(1, &[(10, 10.), (11, 10.)]), &strip(1, &[(10, 9.), (11, 11.)]), 1.);
    assert_eq!(d.at(10.), Some((10., -1.)));
    assert_eq!(d.at(10.49), Some((10., -1.)));
    assert_eq!(d.at(11.), Some((11., 1.)));
    let mut scene = Scene::open(Link::parse("screen=compare&runs=a,b&align=step&hover_step=10"));
    scene.point_at(None);
    assert_eq!(scene.cursor, Some(10.5));
    assert_eq!(d.at(scene.cursor.unwrap()), Some((10., -1.)));
}
#[test]
fn width_four_first_step() {
    let d = Delta::new(&strip(4, &[(4, 10.), (8, 10.)]), &strip(4, &[(4, 11.), (8, 9.)]), 1.);
    assert_eq!(d.at(11.), Some((9.5, -1.)));
    assert_eq!(d.at(8.5), Some((9.5, -1.)));
}
#[test]
fn no_observation_across_refused_interpolation() {
    let a = strip(1, &[(0, 2.), (1, 2.), (10, 2.), (19, 2.)]);
    let b = strip(1, &[(0, 1.), (1, 1.), (2, 1.), (19, 3.), (20, 3.)]);
    let d = Delta::new(&a, &b, 1.);
    assert_eq!(d.points, [(0., -1.), (1., -1.), (19., 1.)]);
    assert_eq!(d.at(10.), None);
}
#[test]
fn interpolated_operands_scale_with_ratio() {
    let a = strip(1, &[(0, 2.), (1, 2.)]);
    let b = strip(1, &[(0, 1.), (2, 5.)]);
    assert_eq!(Delta::new(&a, &b, 1.).at(1.), Some((1., 1.)));
    assert_eq!(Delta::new(&a, &b, 0.5).at(1.), Some((1., 0.)));
    assert_eq!(Delta::new(&a, &b, 2.).at(1.), Some((1., 3.)));
    assert_eq!(b.at(1.).unwrap().median, 1.);
    assert!(Delta::new(&a, &strip(1, &[(2, 1.)]), 1.).points.is_empty());
}
