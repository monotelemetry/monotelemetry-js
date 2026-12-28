import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join, resolve, sep } from "node:path";
import ts from "typescript";

const pkg = JSON.parse(readFileSync("package.json", "utf8"));
const entries = Object.values(pkg.exports).flatMap((entry) => entry.types ?? []);
const options = {
  module: ts.ModuleKind.NodeNext,
  target: ts.ScriptTarget.ES2022,
  lib: ["lib.es2022.d.ts"],
  strict: true,
  noUncheckedIndexedAccess: true,
  skipLibCheck: true,
  noEmitOnError: true,
};
const program = ts.createProgram(entries, options);
const checker = program.getTypeChecker();
const visited = new Set();
const examples = [];
const missing = [];
const dist = resolve("dist") + sep;

function inspect(node, name, requireDoc = true) {
  if (visited.has(node) || !resolve(node.getSourceFile().fileName).startsWith(dist)) return;
  visited.add(node);
  if (ts.getCombinedModifierFlags(node) & (ts.ModifierFlags.Private | ts.ModifierFlags.Protected)) return;
  if (node.name && (ts.isPrivateIdentifier(node.name) || ts.isComputedPropertyName(node.name))) return;

  const callable = ts.isFunctionLike(node) || (node.type && ts.isFunctionTypeNode(node.type));
  const docs = ts.getJSDocCommentsAndTags(node).filter(ts.isJSDoc);
  if ((callable || requireDoc) && !docs.some((doc) => doc.comment?.length)) {
    missing.push(name + " needs a description");
  }
  const snippets = ts
    .getJSDocTags(node)
    .filter((tag) => tag.tagName.text === "example")
    .map((tag) => ts.getTextOfJSDocComment(tag.comment)?.match(/^```ts\n([\s\S]+)\n```$/)?.[1])
    .filter((code) => code?.trim());
  if (callable && !snippets.length) missing.push(name + " needs a TypeScript @example");
  for (const code of snippets) examples.push({ name, code });

  if (ts.isClassDeclaration(node) || ts.isInterfaceDeclaration(node) || ts.isTypeLiteralNode(node)) {
    for (const member of node.members) {
      inspect(member, name + "." + (member.name?.getText() ?? "constructor"));
    }
    for (const clause of node.heritageClauses ?? []) {
      if (clause.token !== ts.SyntaxKind.ExtendsKeyword) continue;
      for (const base of clause.types) {
        for (const decl of checker.getTypeAtLocation(base).symbol?.declarations ?? []) {
          inspect(decl, name, false);
        }
      }
    }
  }
  if (callable) {
    const signature = checker.getSignatureFromDeclaration(ts.isFunctionLike(node) ? node : node.type);
    for (const decl of signature?.getReturnType().symbol?.declarations ?? []) {
      if (ts.isTypeLiteralNode(decl)) inspect(decl, name, false);
    }
  }
}

for (const entry of entries) {
  const source = program.getSourceFile(entry);
  if (!source) throw new Error("Missing declaration file " + entry);
  if (!ts.getJSDocTags(source.statements[0]).some((tag) => tag.tagName.text === "packageDocumentation")) {
    missing.push(entry + " needs @packageDocumentation");
  }
  for (const item of checker.getExportsOfModule(checker.getSymbolAtLocation(source))) {
    const symbol = item.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(item) : item;
    for (const decl of symbol.declarations ?? []) inspect(decl, item.name);
  }
}

if (missing.length) throw new Error(missing.join("\n"));
if (!examples.length) throw new Error("No public examples found");

const dir = mkdtempSync(".doc-examples-");
try {
  const files = examples.map(({ name, code }, index) => {
    const path = join(dir, index + "-" + name + ".mts");
    writeFileSync(path, code);
    return path;
  });
  const samples = ts.createProgram(files, options);
  const result = samples.emit();
  if (result.emitSkipped) {
    throw new Error(
      ts.formatDiagnostics(result.diagnostics, {
        getCurrentDirectory: process.cwd,
        getCanonicalFileName: (file) => file,
        getNewLine: () => "\n",
      }),
    );
  }
  for (const file of files) {
    execFileSync(process.execPath, [file.replace(/\.mts$/, ".mjs")], { timeout: 15000, stdio: "pipe" });
  }
  console.log("Checked and ran " + files.length + " examples from " + entries.length + " entry points.");
} finally {
  rmSync(dir, { recursive: true, force: true });
}
