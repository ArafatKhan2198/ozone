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

type TokenType = 'comment' | 'string' | 'property' | 'number' | 'keyword' | 'literal' | 'function'
  | 'punct' | 'plain';

interface Token {
  type: TokenType;
  text: string;
}

const HIGHLIGHTED_LANGUAGES = ['js', 'javascript', 'jsx', 'ts', 'typescript', 'json'];

const KEYWORDS = new Set([
  'async', 'await', 'break', 'case', 'catch', 'class', 'const', 'continue', 'default', 'delete', 'do', 'else',
  'export', 'finally', 'for', 'function', 'if', 'import', 'in', 'instanceof', 'let', 'new', 'of', 'return', 'switch',
  'this', 'throw', 'try', 'typeof', 'var', 'void', 'while', 'yield'
]);

const LITERALS = new Set(['true', 'false', 'null', 'undefined', 'NaN', 'Infinity']);

// Groups: 1 comment, 2 string, 3 number, 4 word, 5 punctuation, 6 whitespace or any other character.
const TOKEN_SOURCE = '(\\/\\/[^\\n]*|\\/\\*[\\s\\S]*?(?:\\*\\/|$))'
  + '|("(?:\\\\.|[^"\\\\\\n])*"?|\'(?:\\\\.|[^\'\\\\\\n])*\'?|`(?:\\\\[\\s\\S]|[^`\\\\])*`?)'
  + '|(\\d+(?:\\.\\d+)?(?:[eE][+-]?\\d+)?)'
  + '|([A-Za-z_$][\\w$]*)'
  + '|([{}()[\\];,.:<>=!+\\-*/%&|?^~]+)'
  + '|(\\s+|[\\s\\S])';

/** Splits JavaScript or JSON source into tokens. Never throws: unterminated strings and comments end at EOF. */
function tokenize(code: string): Token[] {
  const tokens: Token[] = [];
  const add = (type: TokenType, text: string) => tokens.push({
    type,
    text
  });
  const re = new RegExp(TOKEN_SOURCE, 'g');
  const colonAfter = /\s*:/y;
  const parenAfter = /\s*\(/y;
  let match = re.exec(code);
  while (match !== null) {
    const [text, comment, str, num, word, punct] = match;
    if (comment !== undefined) {
      add('comment', text);
    } else if (str !== undefined) {
      colonAfter.lastIndex = re.lastIndex;
      add(colonAfter.test(code) ? 'property' : 'string', text);
    } else if (num !== undefined) {
      add('number', text);
    } else if (word !== undefined) {
      parenAfter.lastIndex = re.lastIndex;
      let type: TokenType = 'plain';
      if (KEYWORDS.has(text)) {
        type = 'keyword';
      } else if (LITERALS.has(text)) {
        type = 'literal';
      } else if (parenAfter.test(code)) {
        type = 'function';
      }
      add(type, text);
    } else {
      add(punct !== undefined ? 'punct' : 'plain', text);
    }
    match = re.exec(code);
  }
  return tokens;
}

/**
 * Returns the code as lines of tokens. Languages other than JavaScript and JSON come back as plain text.
 * Tokens are rendered as React text nodes by the caller, never as HTML.
 */
export function highlightLines(code: string, language?: string): Token[][] {
  const source = code.endsWith('\n') ? code.slice(0, -1) : code;
  const tokens: Token[] = HIGHLIGHTED_LANGUAGES.includes((language ?? '').toLowerCase())
    ? tokenize(source)
    : [{
      type: 'plain',
      text: source
    }];

  const lines: Token[][] = [[]];
  for (const token of tokens) {
    const parts = token.text.split('\n');
    parts.forEach((part, index) => {
      if (index > 0) {
        lines.push([]);
      }
      if (part) {
        lines[lines.length - 1].push({
          type: token.type,
          text: part
        });
      }
    });
  }
  return lines;
}
