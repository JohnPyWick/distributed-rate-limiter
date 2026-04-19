| Algorithm | Requests | Allowed | Throttled | P95 ms | P99 ms | Mean ms |
|---|---:|---:|---:|---:|---:|---:|
| fixed-window | 48400 | 48252 | 0 | 11.00 | 28.00 | 2.79 |
| sliding-window-log | 9272 | 8949 | 0 | 38.00 | 49.00 | 16.77 |
| sliding-window-counter | 8622 | 8287 | 0 | 41.00 | 55.00 | 18.06 |
| token-bucket | 9609 | 9255 | 0 | 37.00 | 46.00 | 16.16 |
| gcra | 11747 | 11417 | 0 | 36.00 | 57.00 | 13.11 |
