#!/usr/bin/env node
import {
  replace,
} from 'stream-json/filters/replace.js';
import {
  stringer,
} from 'stream-json/stringer.js';
import {
  parser,
} from 'stream-json';
import fs from 'node:fs';
import process from 'node:process';

if (!process.argv[4]) {
  console.error(`Usage: ${process.argv[1]} «input» «output» «new-hostname»`);
}

fs.createReadStream(process.argv[2]).pipe(parser.asStream()).pipe(replace.asStream({
  filter: (stack, chunk) => stack.length === 3 && stack[0] === 'buckets' && stack[2] === 'hostname',
  replacement: process.argv[4],
})).pipe(stringer.asStream()).pipe(fs.createWriteStream(process.argv[3]));
