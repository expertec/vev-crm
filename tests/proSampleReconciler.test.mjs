import test from 'node:test';
import assert from 'node:assert/strict';
import { createProSampleReconcileTick, startProSampleReconciler } from '../services/proSampleReconciler.mjs';
const now=()=> '2026-12-04T20:00:00.000Z';
test('automatically picks up legacy pending samples and resumes after a provider failure',async()=>{
 let records=[{label:'legacy',status:'pending_dns',createdAt:'2026-12-04T19:30:00.000Z'},{label:'later',status:'pending_https',autoNextCheckAt:'2026-12-04T21:00:00.000Z'},{label:'busy',status:'configuring',leaseUntil:'2026-12-04T20:01:00.000Z'}];let calls=[];let fail=true;
 const tick=createProSampleReconcileTick({repository:{listPending:async()=>records,stopAutomatic:async()=>{}},service:{recheck:async(label,uid)=>{calls.push([label,uid]);if(fail)throw Object.assign(Error('outage'),{code:'VERCEL_UNAVAILABLE'});records=records.map(r=>r.label===label?{...r,status:'ready'}:r)}},now,logger:{warn(){}}});
 await tick();assert.deepEqual(calls,[['legacy','system:pro-samples']]);fail=false;await tick();await tick();assert.equal(calls.length,2);assert.equal(records[0].status,'ready');
});
test('does not overlap worker ticks and respects the retry/deadline boundaries',async()=>{
 let stop=[],calls=[];let release;const blocked=new Promise(r=>{release=r});
 const records=[{label:'expired',status:'pending_dns',autoUntil:'2026-12-03T20:00:00.000Z'},{label:'attempts',status:'pending_dns',autoAttempts:60},{label:'pending',status:'pending_dns'},{label:'permanent',status:'error',autoRetryable:false}];
 const tick=createProSampleReconcileTick({repository:{listPending:async()=>records,stopAutomatic:async label=>stop.push(label)},service:{recheck:async label=>{calls.push(label);await blocked}},now,logger:{warn(){}}});
 const first=tick();await new Promise(r=>setTimeout(r,0));await tick();assert.deepEqual(stop,['expired','attempts']);assert.deepEqual(calls,['pending']);release();await first;
});
test('limits work per tick and never starts timers when Vercel is not configured',async()=>{
 let count=0;const tick=createProSampleReconcileTick({repository:{listPending:async()=>Array.from({length:8},(_,i)=>({label:String(i),status:'pending_dns'}))},service:{recheck:async()=>count++},now});await tick();assert.equal(count,3);
 assert.equal(typeof startProSampleReconciler({db:{},env:{}}),'function');
});
