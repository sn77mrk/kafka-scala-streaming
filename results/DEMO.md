# Streaming run

Output folder: `results/out`

| output | rows |
|---|---|
| metrics (5-minute windows closed by the watermark) | 192 |
| rejects (dead letters) | 45 |
| large-amount alerts | 3 |
| velocity alerts | 1 |

## Rejects by reason

| reason | count |
|---|---|
| bad_amount | 15 |
| malformed_json | 20 |
| unsupported_currency | 10 |

## Payments and amount by category (closed windows)

| category | payments | total |
|---|---|---|
| online_shop | 328 | 166716.64 |
| restaurants | 349 | 151135.29 |
| pharmacy | 337 | 150493.74 |
| fuel | 322 | 143714.31 |
| transport | 314 | 136762.60 |
| grocery | 305 | 131995.97 |
