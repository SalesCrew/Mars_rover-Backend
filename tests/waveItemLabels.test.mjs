import assert from 'node:assert/strict';
import {test} from 'node:test';
import pricing from '../src/utils/quarterPricing.ts';
const {prepareWaveCatalog,viennaQuarter}=pricing;
const period=viennaQuarter();
const catalog=['display','kartonware','einzelprodukt'].map((type,i)=>({...period,catalog_key:'food:'+type+':SYN-'+i,item_type:type,artikel_nr:'SYN-'+i,name:'Synthetic catalog '+type,units_per_ve:type==='einzelprodukt'?6:1,price_per_order:(i+1)*60}));
const fields=['displays','kartonwareItems','einzelproduktItems'],tables=['wellen_displays','wellen_kartonware','wellen_einzelprodukte'];
function client(data={}) {
 return {from(table){let rows=structuredClone(table==='quarter_price_catalog'?catalog:data[table]||[]);return {
  select(){return this;},eq(k,v){rows=rows.filter(r=>r[k]===v);return this;},order(){return this;},range(a,b){rows=rows.slice(a,b+1);return this;},limit(n){rows=rows.slice(0,n);return this;},then(resolve,reject){return Promise.resolve({data:rows}).then(resolve,reject);}
 };}};
}
const entry=(i,label)=>({catalogKey:catalog[i].catalog_key,name:label,artikelNr:'FORGED',itemValue:0.01,ve:999,catalogVeSize:999,catalogOrderPrice:0.01});

test('all catalog item types accept descriptions/date labels while deriving SKU, VE and price from catalog',async()=>{
 const original=JSON.stringify(catalog);
 for(let i=0;i<3;i++){
  const body={[fields[i]]:[entry(i,'12.04./15.04. – Synthetic action')]};
  assert.equal(await prepareWaveCatalog(client(),body),true);
  const item=body[fields[i]][0];assert.equal(item.name,'12.04./15.04. – Synthetic action');assert.equal(item.artikelNr,catalog[i].artikel_nr);assert.equal(item.catalogVeSize,catalog[i].units_per_ve);assert.equal(item.ve,catalog[i].units_per_ve);assert.equal(item.catalogOrderPrice,catalog[i].price_per_order);assert.equal(item.itemValue,catalog[i].price_per_order/catalog[i].units_per_ve);
 }
 assert.equal(JSON.stringify(catalog),original);
});

test('description-only edits preserve stored identity/prices/VE and protect unlinked historical labels',async()=>{
 for(let i=0;i<3;i++){
  const old={id:'synthetic-item',welle_id:'wave',name:'Synthetic older label',artikel_nr:catalog[i].artikel_nr,catalog_key:catalog[i].catalog_key,catalog_ve_size:catalog[i].units_per_ve,catalog_order_price:42,item_value:7,ve:catalog[i].units_per_ve};
  const source={[tables[i]]:[old]},body={[fields[i]]:[{...entry(i,'New date – Synthetic label'),id:old.id}]};
  assert.equal(await prepareWaveCatalog(client(source),body,'wave'),false);
  const item=body[fields[i]][0];assert.equal(item.name,'New date – Synthetic label');assert.equal(item.itemValue,7);assert.equal(item.catalogOrderPrice,42);assert.equal(item.ve,old.catalog_ve_size);assert.equal(item.artikelNr,old.artikel_nr);
  const legacy={...old,catalog_key:null};const unlinked={[fields[i]]:[{id:old.id,name:'Attempted rename',itemValue:0.01}]};
  await prepareWaveCatalog(client({[tables[i]]:[legacy]}),unlinked,'wave');assert.equal(unlinked[fields[i]][0].name,legacy.name);assert.equal(unlinked[fields[i]][0].itemValue,7);
 }
});

test('invalid labels and missing identity reject; omitted labels use catalog default; booked SKU replacement stays denied',async()=>{
 for(const value of ['', '   ', 'x'.repeat(256), 'bad\0label', {text:'invalid'}])await assert.rejects(()=>prepareWaveCatalog(client(),{displays:[entry(0,value)]}),/Artikelbeschreibung/);
 const body={displays:[entry(0,undefined)]};await prepareWaveCatalog(client(),body);assert.equal(body.displays[0].name,catalog[0].name);
 await assert.rejects(()=>prepareWaveCatalog(client(),{displays:[{name:'free text only'}]}),/Artikelnummer/);
 const old={id:'synthetic-item',welle_id:'wave',name:'Old',catalog_key:'another-key',artikel_nr:'another-article'};
 await assert.rejects(()=>prepareWaveCatalog(client({wellen_displays:[old],wellen_submissions:[{welle_id:'wave',item_type:'display',item_id:old.id}]}),{displays:[{...entry(0,'Misleading label'),id:old.id}]},'wave'),/bereits Buchungen/);
});
