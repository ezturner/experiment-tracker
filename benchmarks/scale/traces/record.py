# Record real PyTorch traces of a small transformer's training step on the GPU: how big are they, and how many events?
# Usage: python record.py <layers>
import torch,time,json,gzip,os,sys
from torch.profiler import profile,ProfilerActivity as A
L,D=int(sys.argv[1]),512
m=torch.nn.TransformerEncoder(torch.nn.TransformerEncoderLayer(D,8,4*D,batch_first=True,norm_first=True,dropout=0.),L,enable_nested_tensor=False).cuda(); o=torch.optim.AdamW(m.parameters(),fused=False,foreach=False)
def step():
    with torch.autocast("cuda",torch.bfloat16): l=m(torch.randn(4,256,D,device="cuda")).square().mean()
    l.backward(); o.step(); o.zero_grad()
for _ in range(5): step()
torch.cuda.synchronize(); t=time.time(); [step() for _ in range(20)]; torch.cuda.synchronize(); base=(time.time()-t)/20
for name,kw in [("plain",{}),("with stacks",dict(with_stack=True)),("stacks+shapes+memory",dict(with_stack=True,record_shapes=True,profile_memory=True))]:
    n=3
    with profile(activities=[A.CPU,A.CUDA],**kw) as p:
        t=time.time(); [step() for _ in range(n)]; torch.cuda.synchronize(); dt=(time.time()-t)/n
    f=f"tr-{L}-{name.replace(' ','_')}.json"; t=time.time(); p.export_chrome_trace(f); ex=time.time()-t; s=os.path.getsize(f); d=json.load(open(f)); ev=d["traceEvents"]; z=len(gzip.compress(open(f,"rb").read(),1))
    print(f"{L} layers, {name}: {s/n/1e6:.1f} MB/step, gzip {z/n/1e6:.2f} MB/step, {len(ev)/n:,.0f} events/step, step {dt*1e3:.0f} ms vs {base*1e3:.0f} ms, export {ex:.1f} s")
