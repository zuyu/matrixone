"""Ephemeral timing harness. Generate one Go build overlay outside the checkout."""
from pathlib import Path
import json,subprocess,sys
d=Path(sys.argv[1]).resolve()
src=Path('pkg/sql/colexec/mergecte/mergecte.go').resolve()
s=src.read_text()
i=s.index('case sendRecursive:')
j=s.index('for !mergeCTE.ctr.last',i)
before=s[:j]
after=s[j:]
# This buffer exists only while Call consumes the recursive level.
trial=r"""
        const capacity = 16384
        var staged *batch.Batch
        var stageMP *mpool.MPool
        var consumed int
        bypass := mergeCTE.NodeCnt != 1 || !ctr.distinct
        push := func(src *batch.Batch) error {
            added, e := ctr.addBatch(proc,analyzer,src)
            ctr.hasRecursiveRows = ctr.hasRecursiveRows || added
            return e
        }
        flush := func() error {
            if staged == nil || staged.RowCount() == 0 { return nil }
            if e := push(staged); e != nil { return e }
            staged.CleanOnlyData()
            return nil
        }
"""
after=after.replace('if result.Status == vm.ExecYield {','''if result.Status == vm.ExecYield || result.Batch == nil || result.Batch.Last() {
                if e := flush(); e != nil { result.Status=vm.ExecStop; return result,e }
            }
            if result.Status == vm.ExecYield {''',1)
a=after.index('added, err := ctr.addBatch')
z=after.index(' || added',a)+len(' || added')
after=after[:a]+r"""
                src := result.Batch
                n := src.RowCount()
                keys, ok := ctr.keys.(*packedKeys)
                eligible := !bypass && consumed>=parallelRows && n>0 && n<parallelRows && ok && len(keys.set.tables)>1 && !keys.set.narrow && keys.set.crew!=nil && !src.HasSelection() && len(src.Vecs)<=8 && !mayHaveNulls(src.Vecs)
                consumed+=n
                width:=0
                if eligible {
                    for _,v:=range src.Vecs {
                        if !isIntegerKey(v.GetType().Oid) {eligible=false; break}
                        width+=v.GetType().TypeSize()
                    }
                }
                if eligible && staged==nil {
                    reserve,e:=proc.GetCTEMemoryBudget().Reserve(proc.Ctx,uint64(capacity*width))
                    if e!=nil {
                        bypass,eligible=true,false
                    } else {
                        defer reserve.Release()
                        defer ctr.allocation.FreeMetadata()
                        stageMP,e=ctr.allocation.MP(proc)
                        if e==nil { staged,e=ctr.allocation.NewBatch(proc,src) }
                        if staged!=nil { defer ctr.allocation.CleanBatch(proc,staged) }
                        if e==nil { e=staged.PreExtend(stageMP,capacity) }
                        if e==nil { e=reserve.Resize(proc.Ctx,uint64(staged.Allocated())) }
                        if e!=nil { result.Status=vm.ExecStop;return result,e }
                        staged.ShuffleIDX=src.ShuffleIDX
                        analyzer.Alloc(int64(staged.Allocated()))
                    }
                }
                if !eligible || staged.ShuffleIDX!=src.ShuffleIDX {
                    if e:=flush();e!=nil {result.Status=vm.ExecStop;return result,e}
                    if e:=push(src);e!=nil {result.Status=vm.ExecStop;return result,e}
                    continue
                }
                for from:=0;from<n;{
                    step:=min(n-from,capacity-staged.RowCount())
                    if e:=staged.UnionWindow(src,from,step,stageMP);e!=nil {result.Status=vm.ExecStop;return result,e}
                    from+=step
                    if staged.RowCount()==capacity {
                        if e:=flush();e!=nil {result.Status=vm.ExecStop;return result,e}
                    }
                }
""" +after[z:]
dst=d/'timing.go'
dst.write_text(before.replace('import (','import (\n "github.com/matrixorigin/matrixone/pkg/common/mpool"',1)+trial+after)
subprocess.run(['gofmt','-w',dst],check=True)
(d/'timing.json').write_text(json.dumps({'Replace':{str(src):str(dst)}}))
