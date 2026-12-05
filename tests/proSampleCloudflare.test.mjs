import test from 'node:test';
import assert from 'node:assert/strict';
import { createProSampleCloudflare } from '../services/proSampleCloudflare.mjs';
const zone='a'.repeat(32), domain='universidad-cristiana.negociosweb.mx';
const input={label:'universidad-cristiana',domain,dns:{type:'CNAME',name:'universidad-cristiana',value:'abc.vercel-dns-017.com'},verification:[{type:'TXT',domain:'_vercel.negociosweb.mx',value:`vc-domain-verify=${domain},12345678abcdef`}]};
function fixture(options={}){
 const records=structuredClone(options.records||[]),calls=[];
 let lost=false;
 const env={CLOUDFLARE_DNS_API_TOKEN:'private-cloudflare',...(options.env||{})};
 const fetchImpl=async(address,init)=>{
  const url=new URL(address);calls.push({url,...init});assert.equal(url.origin,'https://api.cloudflare.com');assert.equal(init.headers.Authorization,'Bearer private-cloudflare');assert.equal(init.redirect,'error');
  if(options.denied)return Response.json({success:false,errors:[{code:10000,message:'private provider detail'}]},{status:403});
  if(url.pathname==='/client/v4/zones')return Response.json({success:true,result:[{id:zone,name:options.wrongZone?'other.example':'negociosweb.mx',status:'active'}]});
  if(url.pathname===`/client/v4/zones/${zone}`)return Response.json({success:true,result:{id:zone,name:options.wrongZone?'other.example':'negociosweb.mx',status:'active'}});
  if(init.method==='GET')return Response.json({success:true,result:records.filter(r=>r.name===url.searchParams.get('name')),result_info:{total_pages:1}});
  if(init.method==='PATCH'){const r=records.find(r=>url.pathname.endsWith(r.id));Object.assign(r,JSON.parse(init.body));return Response.json({success:true,result:r});}
  assert.equal(init.method,'POST');const data=JSON.parse(init.body);records.push({id:'b'.repeat(32),...data});
  if(options.loseResponse&&!lost){lost=true;throw new Error('lost response after commit');}
  return Response.json({success:true,result:records.at(-1)});
 };
 return {client:createProSampleCloudflare({env,fetchImpl}),records,calls};
}
test('creates DNS-only CNAME and appends TXT while preserving every previous verification',async()=>{
 const previous=[{type:'TXT',name:'_vercel.negociosweb.mx',content:'vc-domain-verify=negociosweb.mx,other1234'},{type:'TXT',name:'_vercel.negociosweb.mx',content:'vc-domain-verify=ventas.negociosweb.mx,other5678'}];
 const f=fixture({records:previous});await f.client.sync(input);await f.client.sync(input);
 assert.equal(f.records.length,4);assert.deepEqual(f.records.slice(0,2),previous);assert.equal(f.records[2].proxied,false);assert.equal(f.records[2].ttl,1);
 assert.equal(f.calls.filter(c=>c.method==='POST').length,2);assert.ok(f.calls.every(c=>!['DELETE','PUT'].includes(c.method)));
});
test('handles a lost successful write without duplicating records',async()=>{
 const f=fixture({loseResponse:true});await f.client.sync(input);assert.equal(f.records.length,2);assert.equal(f.records.filter(r=>r.type==='CNAME').length,1);
});
test('never overwrites a conflicting subdomain',async()=>{
 const original={id:'b'.repeat(32),type:'A',name:domain,content:'192.0.2.1'};
 const f=fixture({records:[original]});await assert.rejects(f.client.sync(input),e=>e.code==='CLOUDFLARE_DNS_CONFLICT');
 assert.deepEqual(f.records,[original]);assert.equal(f.calls.filter(c=>c.method!=='GET').length,0);
});
test('only disables the proxy for the exact matching Vercel CNAME',async()=>{
 const f=fixture({records:[{id:'b'.repeat(32),type:'CNAME',name:domain,content:input.dns.value,proxied:true}]});await f.client.sync(input);
 const patch=f.calls.find(c=>c.method==='PATCH');assert.deepEqual(JSON.parse(patch.body),{proxied:false});assert.equal(f.records[0].proxied,false);
});
test('rejects verification records for other domains and arbitrary destinations before any provider request',async()=>{
 const cases=[{...input,domain:'negociosweb.mx'},{...input,dns:{...input.dns,value:'evil.example'}},{...input,verification:[{type:'TXT',domain:'_vercel.other.example',value:input.verification[0].value}]},{...input,verification:[{type:'TXT',domain:'_vercel.negociosweb.mx',value:'vc-domain-verify=other.negociosweb.mx,12345678'}]}];
 for(const value of cases){const f=fixture();await assert.rejects(f.client.sync(value));assert.equal(f.calls.length,0);}
});
test('checks the configured zone and fails closed on missing credentials or missing permissions',async()=>{
 const f=fixture({wrongZone:true,env:{CLOUDFLARE_ZONE_ID:zone}});await assert.rejects(f.client.sync(input),e=>e.code==='CLOUDFLARE_ZONE_NOT_FOUND');assert.equal(f.records.length,0);
 const denied=fixture({denied:true});await assert.rejects(denied.client.sync(input),e=>e.code==='CLOUDFLARE_DNS_PERMISSION_DENIED'&&!e.message.includes('private provider'));
 const missing=createProSampleCloudflare({env:{},fetchImpl:()=>{throw Error('No request allowed')}});await assert.rejects(missing.sync(input),e=>e.code==='CLOUDFLARE_DNS_NOT_CONFIGURED');
});
