## Runs

| trace | variant | save | replicas | rounds | saves | written KB | median / max commit KB | repeated puts KB | synced KB (up / down) | nodes / blobs KB | duplicated KB | fresh KB | cold / warm ms | Q4 / Q1 round |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| clownschool | asset | pause:2 | 2 | 192 | 202 | 10,770.5 | 49.4 / 380.5 | 2.3 | 37,037.6 (18,810.4 / 18,227.3) | 35,990.2 / 1,047.5 | 58.7 | 889.6 | 839 / 81 | 7.64 |
| clownschool | asset | pause:2 | 3 | 192 | 310 | 15,143.7 | 43.1 / 520.7 | 111.3 | 223,705.1 (100,216.6 / 123,488.5) | 220,993.0 / 2,712.2 | 654.4 | 1,138.3 | 912 / 81 | 1.38 |
| clownschool | asset | pause:5 | 2 | 69 | 77 | 3,141.4 | 39.2 / 142.4 | 0.0 | 11,689.6 (5,966.5 / 5,723.1) | 10,633.4 / 1,056.2 | 83.9 | 658.7 | 586 / 81 | 7.11 |
| clownschool | asset | pause:5 | 3 | 69 | 123 | 3,315.5 | 29.7 / 44.8 | 0.7 | 59,399.0 (25,183.5 / 34,215.5) | 56,645.0 / 2,754.0 | 704.2 | 1,087.5 | 826 / 81 | 3.38 |
| clownschool | fact | pause:2 | 2 | 192 | 202 | 18,349.6 | 52.4 / 772.5 | 789.0 | 58,289.3 (31,218.3 / 27,071.0) | 57,683.0 / 606.3 | 58.7 | 742.8 | 1062 / 81 | 8.63 |
| clownschool | fact | pause:2 | 3 | 192 | 310 | 25,834.2 | 50.3 / 556.5 | 1,848.0 | 319,783.3 (145,318.3 / 174,465.0) | 318,126.0 / 1,657.3 | 654.4 | 1,033.7 | 1626 / 81 | 0.94 |
| clownschool | fact | pause:5 | 2 | 69 | 77 | 3,223.5 | 52.0 / 159.3 | 0.0 | 12,020.1 (6,153.3 / 5,866.8) | 11,016.8 / 1,003.3 | 83.9 | 632.4 | 760 / 81 | 8.20 |
| clownschool | fact | pause:5 | 3 | 69 | 123 | 4,497.7 | 34.9 / 292.2 | 175.3 | 57,982.1 (26,397.4 / 31,584.7) | 55,330.1 / 2,652.0 | 704.2 | 952.6 | 1046 / 81 | 2.85 |
| friendsforever | asset | every:100 | 2 | 261 | 496 | 15,308.3 | 25.3 / 823.2 | 249.4 | 496,848.3 (249,941.9 / 246,906.4) | 494,917.7 / 1,930.7 | 669.2 | 1,457.5 | 1032 / 81 | 3.03 |
| friendsforever | asset | every:1000 | 2 | 53 | 104 | 1,638.2 | 16.1 / 22.8 | 10.2 | 38,132.2 (19,138.4 / 18,993.9) | 36,113.5 / 2,018.8 | 801.0 | 1,152.7 | 863 / 81 | 4.41 |
| friendsforever | fact | every:100 | 2 | 261 | 496 | 51,098.4 | 47.5 / 1,103.8 | 18,738.4 | 602,498.8 (303,736.3 / 298,762.4) | 602,464.6 / 34.2 | 669.2 | 1,088.5 | 999 / 81 | 1.43 |
| friendsforever | fact | every:1000 | 2 | 53 | 104 | 1,518.2 | 14.8 / 21.7 | 10.2 | 29,832.8 (15,011.4 / 14,821.3) | 27,817.0 / 2,015.7 | 801.0 | 1,040.2 | 873 / 81 | 3.85 |

## After one compaction

| trace | variant | save | replicas | snapshot KB | retracted | written KB | synced KB | fresh KB | cold / warm ms |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| clownschool | asset | pause:2 | 2 | 50.5 | 202 | 566.9 | 859.3 | 292.4 | 519 / 81 |
| clownschool | asset | pause:2 | 3 | 50.5 | 310 | 576.8 | 833.9 | 128.5 | 455 / 81 |
| clownschool | asset | pause:5 | 2 | 50.5 | 77 | 257.9 | 463.7 | 122.7 | 371 / 81 |
| clownschool | asset | pause:5 | 3 | 50.5 | 123 | 415.4 | 882.7 | 87.6 | 438 / 81 |
| clownschool | fact | pause:2 | 2 | 50.5 | 202 | 569.8 | 949.7 | 235.0 | 497 / 81 |
| clownschool | fact | pause:2 | 3 | 50.5 | 310 | 1,029.2 | 1,837.0 | 135.0 | 456 / 81 |
| clownschool | fact | pause:5 | 2 | 50.5 | 77 | 262.4 | 1,007.0 | 128.8 | 374 / 81 |
| clownschool | fact | pause:5 | 3 | 50.5 | 123 | 342.9 | 1,675.4 | 89.0 | 359 / 81 |
| friendsforever | asset | every:100 | 2 | 66.3 | 496 | 1,103.4 | 1,446.3 | 289.0 | 600 / 81 |
| friendsforever | asset | every:1000 | 2 | 66.3 | 104 | 371.0 | 541.2 | 170.2 | 472 / 81 |
| friendsforever | fact | every:100 | 2 | 66.3 | 496 | 1,568.3 | 1,689.3 | 113.1 | 449 / 81 |
| friendsforever | fact | every:1000 | 2 | 66.3 | 104 | 152.3 | 1,275.8 | 77.8 | 354 / 81 |

## Growth over the document's life (mean per round, by quarter)

| trace | variant | save | replicas | Q1 synced KB | Q2 | Q3 | Q4 | Q1 batch KB | Q4 batch KB |
|---|---|---|---|---:|---:|---:|---:|---:|---:|
| clownschool | asset | pause:2 | 2 | 64.7 | 90.2 | 117.6 | 494.1 | 1.9 | 1.8 |
| clownschool | asset | pause:2 | 3 | 502.6 | 1,456.5 | 1,831.9 | 693.3 | 2.1 | 1.8 |
| clownschool | asset | pause:5 | 2 | 61.9 | 74.4 | 97.4 | 421.0 | 5.3 | 4.8 |
| clownschool | asset | pause:5 | 3 | 266.1 | 813.9 | 1,349.3 | 935.3 | 5.9 | 4.6 |
| clownschool | fact | pause:2 | 2 | 89.0 | 148.0 | 171.1 | 767.8 | 1.9 | 1.8 |
| clownschool | fact | pause:2 | 3 | 882.2 | 2,491.7 | 2,268.3 | 828.0 | 2.1 | 1.8 |
| clownschool | fact | pause:5 | 2 | 60.0 | 63.5 | 83.1 | 468.9 | 5.3 | 4.8 |
| clownschool | fact | pause:5 | 3 | 308.6 | 834.1 | 1,236.9 | 901.6 | 5.9 | 4.6 |
| friendsforever | asset | every:100 | 2 | 795.4 | 1,630.2 | 2,367.5 | 2,424.9 | 2.0 | 2.0 |
| friendsforever | asset | every:1000 | 2 | 235.7 | 597.8 | 925.1 | 1,044.8 | 9.9 | 9.4 |
| friendsforever | fact | every:100 | 2 | 1,591.0 | 2,215.2 | 2,576.7 | 2,284.7 | 2.0 | 2.0 |
| friendsforever | fact | every:1000 | 2 | 200.6 | 502.8 | 697.3 | 769.1 | 9.9 | 9.4 |

## Decision rule (full clownschool, 3 replicas)

- Asset / fact at 5 s: synced 1.024, written 0.737.
- Within 10% on both: True. Asset wins after compaction: False.
- Cold open on 80 ms / 20 Mbps: fact 1046 ms, asset 826 ms; over 2x and over 500 ms: False.
- asset at 2 s costs 3.81x the 5 s total; over 3x: True.
- asset at 5 s syncs 59.40 MB; last / first quarter mean round 3.38x. Stop: True.

Rows that apply:

- **Use assets**
- **Keep 5 s as the shortest automatic pause**
- **Stop and take the numbers to the maintainer**
