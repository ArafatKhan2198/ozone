/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import { highlightLines } from '@/v2/utils/highlight';

const typesOf = (code: string, language = 'javascript') =>
  highlightLines(code, language).flat().filter(t => t.type !== 'plain' && t.type !== 'punct')
    .map(t => `${t.type}:${t.text}`);

describe('highlightLines', () => {
  it('classifies JavaScript tokens', () => {
    expect(typesOf('const n = 42; // done')).toEqual(['keyword:const', 'number:42', 'comment:// done']);
    expect(typesOf('return call("x", true);')).toEqual(['keyword:return', 'function:call', 'string:"x"', 'literal:true']);
  });

  it('marks JSON keys as properties and values as strings', () => {
    expect(typesOf('{"a": "b"}', 'json')).toEqual(['property:"a"', 'string:"b"']);
  });

  it('keeps every character: joining the tokens gives back the source', () => {
    const code = 'const a = `x\ny`;\n/* open\ncomment';
    const joined = highlightLines(code, 'js').map(line => line.map(t => t.text).join('')).join('\n');
    expect(joined).toBe(code);
  });

  it('splits multi-line tokens into lines and drops one trailing newline', () => {
    expect(highlightLines('a\nb\n', 'js')).toHaveLength(2);
  });

  it('leaves other languages as plain text and never treats code as HTML', () => {
    const lines = highlightLines('<b>const</b>', 'bash');
    expect(lines).toEqual([[{
      type: 'plain',
      text: '<b>const</b>'
    }]]);
  });
});
