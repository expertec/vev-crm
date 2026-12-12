import test from 'node:test';
import assert from 'node:assert/strict';
import { createPresentationContextReader, presentationParts, presentationStoragePath } from '../services/presentationContext.js';

// A small real ZIP fixture; no shell tools or files are needed for document tests.
function archive(files) {
  const local = [], directory = [];
  let offset = 0;
  for (const [name, content] of Object.entries(files)) {
    const filename = Buffer.from(name), data = Buffer.from(content);
    let crc = 0xffffffff;
    for (const byte of data) {
      crc ^= byte;
      for (let bit = 0; bit < 8; bit++) crc = crc & 1 ? (crc >>> 1) ^ 0xedb88320 : crc >>> 1;
    }
    crc = (crc ^ 0xffffffff) >>> 0;
    const header = Buffer.alloc(30);
    header.writeUInt32LE(0x04034b50); header.writeUInt16LE(20, 4); header.writeUInt32LE(crc, 14);
    header.writeUInt32LE(data.length, 18); header.writeUInt32LE(data.length, 22); header.writeUInt16LE(filename.length, 26);
    const entry = Buffer.concat([header, filename, data]);
    local.push(entry);
    const central = Buffer.alloc(46);
    central.writeUInt32LE(0x02014b50); central.writeUInt16LE(20, 4); central.writeUInt16LE(20, 6);
    central.writeUInt32LE(crc, 16); central.writeUInt32LE(data.length, 20); central.writeUInt32LE(data.length, 24);
    central.writeUInt16LE(filename.length, 28); central.writeUInt32LE(offset, 42);
    directory.push(Buffer.concat([central, filename])); offset += entry.length;
  }
  const central = Buffer.concat(directory), end = Buffer.alloc(22);
  end.writeUInt32LE(0x06054b50); end.writeUInt16LE(directory.length, 8); end.writeUInt16LE(directory.length, 10);
  end.writeUInt32LE(central.length, 12); end.writeUInt32LE(offset, 16);
  return Buffer.concat([...local, central, end]);
}

const name = 'example.firebasestorage.app';
const url = `https://storage.googleapis.com/${name}/docs/cliente-123.pdf?signature=abc`;
const pdf = Buffer.from('%PDF-1.4\ncontenido ficticio');

test('lee solo objetos del almacenamiento propio del chat y rechaza URLs ajenas', () => {
  assert.equal(presentationStoragePath(url, name), 'docs/cliente-123.pdf');
  assert.equal(presentationStoragePath(`https://firebasestorage.googleapis.com/v0/b/${name}/o/docs%2Farchivo.pdf?alt=media`, name), 'docs/archivo.pdf');
  for (const invalid of ['http://localhost/private', 'https://evil.example/archivo.pdf', `https://storage.googleapis.com/otro/docs/file.pdf`, `https://storage.googleapis.com/${name}/private/secret.json`, `https://user:pass@storage.googleapis.com/${name}/docs/file.pdf`, `https://storage.googleapis.com/${name}/docs/%2e%2e/private`]) {
    assert.equal(presentationStoragePath(invalid, name), '');
  }
});

test('envía el PDF completo a la lectura visual y conserva un resumen reutilizable en el mensaje', async () => {
  let stored, calls = 0;
  const read = createPresentationContextReader({ bucket: { name, file: object => {
    assert.equal(object, 'docs/cliente-123.pdf');
    return { getMetadata: async () => [{ size: pdf.length, contentType: 'application/pdf' }], download: async () => [pdf] };
  } }, request: async (resource, body, options) => {
    calls++; assert.equal(resource, 'responses');
    assert.equal(body.input[0].content[0].type, 'input_file');
    assert.equal(body.input[0].content[0].file_data, `data:application/pdf;base64,${pdf.toString('base64')}`);
    assert.match(body.instructions, /texto y las imágenes/);
    assert.equal(options.usageContext.leadId, 'cliente');
    return { output_text: 'Empresa Jiga: instalaciones industriales en Monterrey.' };
  } });
  const message = { mediaUrl: url, ref: { update: async patch => { stored = patch.documentAnalysis; } } };
  const result = await read(message, { leadId: 'cliente' });
  assert.match(result.text, /instalaciones industriales/);
  assert.equal(stored.sourceUrl, url);
  await read({ ...message, documentAnalysis: stored });
  assert.equal(calls, 1);
});

test('PowerPoint extrae texto e imágenes asociadas a cada diapositiva sin usar enlaces externos', async () => {
  const image = Buffer.from([137, 80, 78, 71, 13, 10, 26, 10]);
  const pptx = archive({
    'ppt/slides/slide10.xml': '<p:sld><a:t>Servicio diez</a:t><c:chart/></p:sld>',
    'ppt/slides/slide2.xml': '<p:sld><a:t>Jiga &amp; Asociados</a:t><a:t>Instalación industrial</a:t><a:blip r:embed="rId1"/><a:blip r:embed="external"/></p:sld>',
    'ppt/slides/_rels/slide2.xml.rels': '<Relationships><Relationship Id="rId1" Target="../media/image1.png"/><Relationship Id="external" TargetMode="External" Target="https://evil.example/image.png"/></Relationships>',
    'ppt/media/image1.png': image,
    'ignored.txt': 'Contenido ajeno que no debe enviarse',
  });
  const result = await presentationParts(pptx, 'pptx');
  assert.match(result.content[0].text, /slide2.xml:\nJiga & Asociados\nInstalación industrial/);
  assert.equal(result.content[1].type, 'input_image');
  assert.equal(result.content[1].image_url, `data:image/png;base64,${image.toString('base64')}`);
  assert.match(result.content[2].text, /slide10/);
  assert.doesNotMatch(JSON.stringify(result), /evil.example|Contenido ajeno/);
  assert.match(result.warnings[0], /gráficos/);
});

test('notifica imágenes de PowerPoint no compatibles en lugar de afirmar que se leyeron', async () => {
  const pptx = archive({
    'ppt/slides/slide1.xml': '<p:sld><a:t>Empresa</a:t><a:blip r:embed="rId1"/></p:sld>',
    'ppt/slides/_rels/slide1.xml.rels': '<Relationships><Relationship Id="rId1" Target="../media/vector.emf"/></Relationships>',
    'ppt/media/vector.emf': 'vector',
  });
  const result = await presentationParts(pptx, 'pptx');
  assert.match(result.warnings[0], /vectoriales/);
});

test('rechaza documentos corruptos y excesivos sin llamar al modelo', async () => {
  await assert.rejects(() => presentationParts(Buffer.from('no pdf'), 'pdf'), /PDF válido/);
  await assert.rejects(() => presentationParts(Buffer.from('no zip'), 'pptx'));
  const read = createPresentationContextReader({ bucket: { name, file: () => ({
    getMetadata: async () => [{ size: 21 * 1024 * 1024, contentType: 'application/pdf' }],
    download: async () => assert.fail('No debe descargar archivos excesivos'),
  }) }, request: async () => assert.fail('No debe consumir la API') });
  await assert.rejects(() => read({ mediaUrl: url }), /20 MB/);
});
