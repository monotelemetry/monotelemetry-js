import fs from "node:fs";

export function captureDiagnostics(t) {
  const write = fs.writeSync;
  let text = "";
  t.mock.method(fs, "writeSync", (fd, data, ...args) => {
    if (fd !== 2) return write(fd, data, ...args);
    text += data;
    return Buffer.byteLength(data);
  });
  return () => text;
}
