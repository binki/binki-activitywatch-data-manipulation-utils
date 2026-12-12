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
import {
  Transform,
} from 'node:stream';

if (!process.argv[4]) {
  console.error(`Usage: ${process.argv[1]} «inputA» «inputB» «output»`);
}

const output = stringer.asStream();
output.pipe(fs.createWriteStream(process.argv[4]));
fs.createReadStream(process.argv[2]).pipe(parser.asStream()).pipe((() => {
  let stack = [];
  let pastData = false;
  let seenKey;
  return new Transform({
    objectMode: true,
    transform: function (chunk, encoding, callback){
      switch (chunk.name) {
      case 'keyValue':
        seenKey = chunk.value;
        break;
      case 'startArray':
      case 'startObject':
        stack.push(seenKey);
        break;
      case 'endArray':
      case 'endObject':
        if (!pastData && stack.length === 4 && stack[3] === 'events') {
          pastData = true;
          stack.pop();
          // Now spin up the second input. And intercept everything up until the actual event stream.
          const bStack = [];
          let bReachedData = false;
          let bPastData = false;
          let bSeenKey;
          const inputB = fs.createReadStream(process.argv[3]).pipe(parser.asStream()).pipe(new Transform({
            objectMode: true,
            transform: function (chunk, encoding, callback) {
              switch (chunk.name) {
              case 'keyValue':
                bSeenKey = chunk.value;
                break;
              case 'startArray':
              case 'startObject':
                bStack.push(bSeenKey);
                if (!bReachedData && bStack.length === 4 && bStack[3] === 'events') {
                  bReachedData = true;
                  // Do not call this.push() here because the output is already in the middle of the array.
                  callback(null);
                  return;
                }
                break;
              case 'endArray':
              case 'endObject':
                if (bReachedData && !bPastData && bStack.length === 4) {
                  bPastData = true;
                }
                bStack.pop();
                break;
              }
              if (bReachedData && !bPastData) {
                this.push(chunk);
              }
              callback(null);
            }
          }));
          inputB.on('end', () => {
            this.push(chunk);
            callback(null);
          });
          inputB.pipe(output, {
            // Disable end emission from the second stream so that the output remains open for our remaining tokens.
            end: false,
          });
          return;
        }
        stack.pop();
        break;
      }
      this.push(chunk);
      callback(null);
    },
  });
})()).pipe(output);
