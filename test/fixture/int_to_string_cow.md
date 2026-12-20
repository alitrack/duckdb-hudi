# Integer to string evolution with column statistics

Unmodified [Apache Hudi RS fixture](https://github.com/apache/hudi-rs/blob/3c33a7348be81dc729518bd11519f7250530543f/crates/test/data/schema_evolution/int_to_string_cow.zip) from [PR 1300](https://github.com/apache/hudi-rs/pull/1300), under the [Apache License 2.0](LICENSE.hudi-rs).
Git blob `e2bd866a9409503dcf929c701f75c7fc6320d466`.

Spark wrote a CoW table with Hudi 1.2.1. The first file holds integers 9, 50 and 100. The second holds the string `7`. The metadata table indexes `v`. See [issue 1279](https://github.com/apache/hudi-rs/issues/1279).

## Upstream NOTICE

Apache Hudi RS
Copyright 2023 The Apache Software Foundation

This product includes software developed at
The Apache Software Foundation (http://www.apache.org/).
