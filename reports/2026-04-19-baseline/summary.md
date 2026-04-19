| Algorithm | Requests | Allowed | Throttled | P95 ms | P99 ms | Mean ms |
|---|---:|---:|---:|---:|---:|---:|
| fixed-window | 245029 | 100 | 244929 | 5.00 | 7.00 | 2.11 |
| sliding-window-log | 244777 | 100 | 244677 | 5.00 | 7.00 | 2.11 |
| sliding-window-counter | 250917 | 100 | 250817 | 5.00 | 7.00 | 2.04 |
| token-bucket | 235069 | 116 | 234953 | 5.00 | 7.00 | 2.21 |
| gcra | 240893 | 117 | 240776 | 6.00 | 7.00 | 2.15 |
