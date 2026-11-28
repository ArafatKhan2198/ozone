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

/**
 * Guest source installed before user code. It only calls recon.call.
 * The cursor field names come from each result's `next`, which the server fills in.
 */
export const GUEST_PRELUDE = `
recon.paginate = async function* (tool, args, opts) {
  var maxPages = 1000;
  if (opts && typeof opts.maxPages === 'number') {
    maxPages = opts.maxPages;
  }
  var seen = {};
  var pageArgs = args || {};
  for (var i = 0; i < maxPages; i++) {
    var page = await recon.call(tool, pageArgs);
    yield page;
    var next = page ? page.next : null;
    if (next == null || next.value == null || next.value === '') {
      return;
    }
    var token = String(next.param) + '\\0' + String(next.value);
    if (seen[token]) {
      throw new Error('paginate: repeated cursor');
    }
    seen[token] = true;
    var merged = {};
    var source = args || {};
    for (var key in source) {
      if (Object.prototype.hasOwnProperty.call(source, key)) {
        merged[key] = source[key];
      }
    }
    merged[next.param] = next.value;
    pageArgs = merged;
  }
};
`;
