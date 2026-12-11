#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Score index test answers: uv run --with pyyaml tools/okf_score.py work/okf_eval/t1_answers.json [--held-out]"""
import json
import os
import sys

import yaml

C = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
ans = json.load(open(sys.argv[1]))
qs = {q["id"]: q for q in yaml.safe_load(open(os.path.join(C, "okf_src/eval/questions.yaml")))}
hit = first = n = 0
for qid, a in sorted(ans.items()):
    q = qs[qid]
    exp = q["expect"]
    h = any(p in exp for p in a[:3])
    f = bool(a) and a[0] in exp
    n += 1
    hit += h
    first += f
    if not (h and f):
        print("%s %s top3=%s expect=%s | %s" % (qid, "MISS" if not h else "not-first", a[:3], exp, q["question"][:70]))
print("questions %d, hit in top 3: %d (%.0f%%), first: %d (%.0f%%)" % (n, hit, 100 * hit / n, first, 100 * first / n))
