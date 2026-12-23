# Download resource usage (snapshot 2026-12-23 08:10 UTC)

## Azure VMs (Azure Monitor, hourly)

| VM | hours with data | network in (TB) | network out (TB) | mean CPU % | peak hourly CPU % |
|---|---|---|---|---|---|
| cc-downloader-v2-1 | 222 | 101.4 | 0.33 | 84 | 99 |
| cc-downloader-v2-2 | 145 | 79.3 | 0.42 | 96 | 99 |

Network in includes retries, SSH and package installs; hours with no traffic (deallocated) are excluded from the CPU mean.

## All hosts (controller DB, per finished chunk)

| host | chunks | WET files | WET TB (last run) | docs kept |
|---|---|---|---|---|
| azure1 | 1454 | 724,011 | 93.8 | 74,300,094 |
| azure2 | 1156 | 575,320 | 73.4 | 43,630,011 |
| genkai | 5739 | 2,866,379 | 325.5 | 377,292,529 |
| lab | 1601 | 800,328 | 87.7 | 104,561,905 |
| mpi1 | 1105 | 552,169 | 60.7 | 72,589,250 |
| mpi2 | 1101 | 550,500 | 60.6 | 72,264,953 |
| mpi3 | 1102 | 551,000 | 60.5 | 72,351,156 |
| office | 4395 | 2,194,471 | 242.0 | 289,910,113 |
| **total** | 17653 | 8,814,178 | 1004.3 | 1,106,900,011 |

WET TB counts the final run of each chunk only, so bytes fetched before a job was restarted (and resumed from its part files) are missing; it is a lower bound on what was downloaded.
