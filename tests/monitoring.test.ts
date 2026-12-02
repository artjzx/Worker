import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, rmSync, writeFileSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { LocalFileSystem } from '../src/local-file-system.ts';
import { Monitor, MonitorRepository, type Notifier, type OutboxItem } from '../src/monitoring.ts';
import { reconnectDelay } from '../src/config.ts';
import { runService } from '../src/service.ts';
import type { FileSystem } from '../src/file-system.ts';

class Sender implements Notifier {
  sent: string[]=[]; fail=false;
  async send(item: OutboxItem) { if(this.fail) throw new Error('offline'); this.sent.push(item.text); }
}
function fixture() {
  const dir=mkdtempSync(join(tmpdir(),'worker-monitor-'));
  const root=join(dir,'remote'); mkdirSync(join(root,'incoming'),{recursive:true});
  const repo=new MonitorRepository(join(dir,'state.sqlite')); const fs=new LocalFileSystem(root); const sender=new Sender();
  let now=100000;
  const monitor=new Monitor(fs,repo,sender,{root:join(root,'incoming'),extensions:new Set(['.mp4']),stableForMs:1000,stabilitySamples:2,
    rules:[{name:'processing-stalled',pathTemplate:'{path}.processing',timeoutMs:1000}],scanLimit:100},()=>now);
  return {dir,root,repo,fs,sender,monitor,setNow:(n:number)=>now=n};
}

test('new video is detected and becomes stable only after unchanged samples and duration',async()=>{
  const f=fixture(); try {
    const video=join(f.root,'incoming','clip.mp4'); writeFileSync(video,'first');
    await f.monitor.scan(); assert.equal(f.repo.getFile(video)?.state,'observing');
    f.setNow(100500); await f.monitor.scan(); assert.equal(f.repo.getFile(video)?.state,'observing');
    f.setNow(101100); await f.monitor.scan(); assert.equal(f.repo.getFile(video)?.state,'stable');
    writeFileSync(video,'changed-size'); f.setNow(101200); await f.monitor.scan();
    assert.equal(f.repo.getFile(video)?.state,'observing');
  } finally {f.repo.close();rmSync(f.dir,{recursive:true,force:true});}
});

test('configured status rule opens an incident and recovery closes it',async()=>{
  const f=fixture(); try {
    const video=join(f.root,'incoming','clip.mp4'); writeFileSync(video,'data');
    f.setNow(100000); await f.monitor.scan();
    f.setNow(102200); await f.monitor.scan();
    assert.equal(f.repo.active(video).some(i=>i.kind==='processing-stalled'),true);
    const marker=video+'.processing'; writeFileSync(marker,'active'); f.setNow(102300); await f.monitor.scan();
    assert.equal(f.repo.active(video).length,0);
    assert.equal(f.repo.due(102300).some(o=>o.text.includes('ПРОБЛЕМА УСТРАНЕНА')),true);
  } finally {f.repo.close();rmSync(f.dir,{recursive:true,force:true});}
});

test('deleting a previously observed video opens one incident and restoring it sends recovery',async()=>{
  const f=fixture(); try {
    const video=join(f.root,'incoming','clip.mp4'); writeFileSync(video,'video');
    await f.monitor.scan(); rmSync(video);
    f.setNow(100100); await f.monitor.scan();
    assert.equal(f.repo.active(video).some(issue=>issue.kind==='source_missing'),true);
    assert.equal(f.repo.due(100100).filter(item=>item.text.includes('ПРОПАЛ ИСХОДНЫЙ ФАЙЛ')).length,1);
    writeFileSync(video,'restored'); f.setNow(100200); await f.monitor.scan();
    assert.equal(f.repo.active(video).length,0);
    assert.equal(f.repo.due(100200).some(item=>item.text.includes('ПРОБЛЕМА УСТРАНЕНА')),true);
  } finally {f.repo.close();rmSync(f.dir,{recursive:true,force:true});}
});

test('a failed directory scan does not create a false missing-video incident',async()=>{
  const f=fixture(); try {
    const video=join(f.root,'incoming','clip.mp4'); writeFileSync(video,'video');
    await f.monitor.scan();
    const inaccessible: FileSystem={
      async connect(){}, async list(){throw new Error('permission denied');}, async stat(){return undefined;},
      createReadStream(){throw new Error('unused');}, async close(){},
    };
    const monitor=new Monitor(inaccessible,f.repo,f.sender,{root:join(f.root,'incoming'),extensions:new Set(['.mp4']),stableForMs:1000,stabilitySamples:2,rules:[],scanLimit:100},()=>100100);
    await assert.rejects(monitor.scan(),/permission denied/);
    assert.equal(f.repo.active(video).some(issue=>issue.kind==='source_missing'),false);
  } finally {f.repo.close();rmSync(f.dir,{recursive:true,force:true});}
});

test('Telegram outbox retries with bounded exponential delay and reconnect backs off',async()=>{
  const f=fixture(); try {
    const video=join(f.root,'incoming','clip.mp4'); writeFileSync(video,'data');
    await f.monitor.scan(); f.setNow(101100); await f.monitor.scan();
    f.sender.fail=true; await f.monitor.flushOutbox(101100);
    assert.equal(f.repo.due(103099).length,0);
    assert.equal(f.repo.due(103100).length,1);
    assert.deepEqual([reconnectDelay(1,60000),reconnectDelay(2,60000),reconnectDelay(20,60000)],[1000,2000,60000]);
  } finally {f.repo.close();rmSync(f.dir,{recursive:true,force:true});}
});

test('service reconnects after a failure, closes transports, and stops gracefully',async()=>{
  const controller=new AbortController(); let created=0; let closed=0; let cycles=0; const waits:number[]=[];
  const makeFs=():FileSystem=>{
    const id=++created;
    return { async connect(){if(id===1)throw new Error('offline');}, async list(){return [];}, async stat(){return undefined;},
      createReadStream(){throw new Error('unused');}, async close(){closed++;} };
  };
  await runService({createFileSystem:makeFs,intervalMs:250,reconnectMaxMs:5000,signal:controller.signal,
    cycle:async()=>{cycles++;controller.abort();}, wait:async(ms)=>{waits.push(ms);},
  });
  assert.equal(created,2); assert.equal(closed,2); assert.equal(cycles,1); assert.deepEqual(waits,[1000,250]);
});
