import { createHash } from 'node:crypto';
import { writeFileSync } from 'node:fs';

const outputPath = process.argv[2];
if (!outputPath) {
  console.error('usage: node tools/web-smoke-v2-fixture.mjs <output.torrent>');
  process.exit(2);
}

const bytes = (value) => {
  const buffer = Buffer.isBuffer(value) ? value : Buffer.from(value);
  return Buffer.concat([Buffer.from(`${buffer.length}:`), buffer]);
};
const integer = (value) => Buffer.from(`i${value}e`);
const dictionary = (entries) => {
  const sorted = [...entries].sort(([left], [right]) => Buffer.compare(left, right));
  return Buffer.concat([
    Buffer.from('d'),
    ...sorted.flatMap(([key, value]) => [bytes(key), value]),
    Buffer.from('e'),
  ]);
};

const fileRoot = createHash('sha256').update('x').digest();
const fileProperties = dictionary([
  [Buffer.from('length'), integer(1)],
  [Buffer.from('pieces root'), bytes(fileRoot)],
]);
const info = dictionary([
  [
    Buffer.from('file tree'),
    dictionary([
      [Buffer.from('file.bin'), dictionary([[Buffer.alloc(0), fileProperties]])],
    ]),
  ],
  [Buffer.from('meta version'), integer(2)],
  [Buffer.from('name'), bytes('bundle')],
  [Buffer.from('piece length'), integer(16 * 1024)],
]);
const metainfo = dictionary([
  [Buffer.from('announce'), bytes('http://127.0.0.1:1/announce')],
  [Buffer.from('info'), info],
  [Buffer.from('piece layers'), dictionary([])],
]);

writeFileSync(outputPath, metainfo);
process.stdout.write(createHash('sha256').update(info).digest('hex'));
