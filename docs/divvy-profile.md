# Chicago Divvy feed profile

On December 10, 2026, Divvy’s English GBFS 2.3 feed reported 2,088 stations and 1,586 free vehicles. The collector fetched 2,051,414 bytes of decoded JSON for one complete pass. Station status, station information and free-bike status accounted for 99.7% of those bytes. The discovery document offered English, Spanish and French, and its version catalog advertised v1.1 and v2.3. The system ID was `lyft_chi` and the local time zone was `America/Chicago`. [City of Chicago source listing](https://data.cityofchicago.org/Transportation/Divvy-Bicycle-Stations/bbyy-e7gq) · [Divvy discovery](https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json) · [Version catalog](https://gbfs.lyft.com/gbfs/2.3/chi/en/gbfs_versions.json)

## Feed inventory

Counts come from the first sample at 17:20:43 UTC (11:20:43 a.m. Chicago time). Every document reported `ttl: 60`. Bytes are decoded response-body sizes, including the GBFS envelope, in the producer’s original formatting.

| Feed | Grain and count | Bytes |
| --- | --- | ---: |
| `station_status` | 2,088 station availability records, including available and disabled bikes and docks, operating flags, report times and vehicle-type counts | 879,667 |
| `station_information` | 2,088 station locations with names and capacities | 683,650 |
| `free_bike_status` | 1,586 individual vehicles with coordinates and estimated range, comprising 1,064 e-bikes and 522 scooters | 482,349 |
| `gbfs` | 12 feed names in each of 3 languages, including the discovery document itself | 3,589 |
| `system_pricing_plans` | 3 plans | 790 |
| `vehicle_types` | 3 types covering conventional bicycles, electric-assist bicycles and electric scooters | 408 |
| `system_information` | 1 system | 289 |
| `gbfs_versions` | 2 versions | 233 |
| `system_calendar` | 1 service calendar | 150 |
| `system_regions` | 1 named region, Evanston | 121 |
| `system_hours` | 0 rental-hours entries | 87 |
| `system_alerts` | 0 alerts | 81 |

## Refresh measurements

The collector made nine requests to each of four English endpoints, 65 seconds apart, from 17:20:43 to 17:29:23 UTC. Including the initial inventory, there were 44 successful responses. Each endpoint below had a **median 60-second interval** between consecutive observed `last_updated` values. The age at receipt is the collector’s UTC response time minus `last_updated`. Entity comparisons used `station_id` or `bike_id`, ignoring the order of the outer array.

| Endpoint | Observed source intervals | Age at receipt | Consecutive pairs with changed records |
| --- | ---: | ---: | ---: |
| `station_status` | 60 s | 37–77 s | 8 of 8 |
| `free_bike_status` | 59–61 s | 38–78 s | 8 of 8 |
| `station_information` | 59–119 s | 13–67 s | 0 of 8 |
| `system_alerts` | 60 s | 39–79 s | 0 of 8 |

Divvy’s reported TTL and the measured intervals support polling its status feeds once a minute. The sample came through one CDN location, with 35 cache hits in 36 requests to these four endpoints. A 119-second gap between observed station-information versions can arise from a missed version between polls. These observations describe availability at the collector over this window.

All 2,088 station information records matched across all nine samples, although their array order changed every time. Station status had 723–772 changed rows per consecutive pair. In the first pair, 718 of 739 changed rows differed only in `last_reported`. Free-vehicle counts ranged from 1,586 to 1,591. Matching records by ID avoids storing new station metadata just because the source reordered it.

## Interpreting the observations

- The first paired station files each had 2,088 distinct, nonempty station IDs, with a one-to-one match across the files. Store the IDs as strings. Some values exceed the exact integer range of a JavaScript number.
- The median age of a station’s `last_reported` relative to the file’s `last_updated` was 127 seconds. **907 of 2,088** station reports were older than 24 hours. One carried Unix timestamp `86400`, January 2, 1970 UTC. Use the row timestamp when assessing freshness and keep the original value available for audit.
- The sum of `vehicle_types_available[].count` differed from `num_bikes_available` at 287 stations. At 281 of these, the difference equaled the scooter count. Retain the source totals alongside the type breakdown and select the measure that matches the research question.
- All 1,586 free-vehicle IDs were distinct within the observation. GBFS 2.3 requires ID rotation after trips, so a count of distinct IDs over time measures observed identifiers and cannot establish fleet size or trip counts. [GBFS 2.3 vehicle ID definition](https://github.com/MobilityData/gbfs/blob/v2.3/gbfs.md#free_bike_statusjson)

To repeat the station checks against the current feed, run this with `curl` and `jq`. The result includes the source timestamp so it can be matched to an archived observation.

```sh
curl -fsSL --compressed https://gbfs.lyft.com/gbfs/2.3/chi/en/station_status.json |
  jq '.last_updated as $t | .data.stations as $s | {
    last_updated: $t,
    stations: ($s | length),
    distinct_station_ids: ($s | map(.station_id) | unique | length),
    reports_older_than_a_day: ($s | map(select($t - .last_reported > 86400)) | length),
    type_sum_differs: ($s | map(select(
      (.vehicle_types_available | map(.count) | add // 0) != .num_bikes_available
    )) | length)
  }'
```

To repeat the refresh measurement, use the English URLs returned by discovery. This example fetches four concurrent responses per round, records receipt times, and waits 65 seconds between completed rounds. To compare entity contents, sort by the source ID and canonicalize the JSON, as shown for station information.

```sh
samples=$(mktemp -d)
curl -fsSL --compressed https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json > "$samples/gbfs.json"
for round in 0 1 2 3 4 5 6 7 8; do
  mkdir "$samples/$round"
  for name in station_status free_bike_status station_information system_alerts; do
    url=$(jq -r --arg n "$name" '.data.en.feeds[] | select(.name == $n).url' "$samples/gbfs.json")
    (
      curl -fsSL --compressed "$url" > "$samples/$round/$name.json" &&
        date -u +%FT%TZ > "$samples/$round/$name.received"
    ) &
  done
  wait
  if [ "$round" != 8 ]; then sleep 65; fi
done
for file in "$samples"/*/station_status.json; do jq -r .last_updated "$file"; done
for file in "$samples"/*/station_information.json; do
  jq -cS '.data.stations | sort_by(.station_id)' "$file" | cksum
done
```

## Public redistribution

Divvy’s v2.3 system information supplied neither a license ID nor a license URL in this sample. Version 2.3 recommends publishing a license and leaves the URL optional. The Mobility Database listing displays CC BY 4.0, but a documented catalog issue explains that this label can appear automatically when a v2.3 feed omits its license. The listing alone cannot establish which terms the operator granted. [Divvy system information](https://gbfs.lyft.com/gbfs/2.3/chi/en/system_information.json) · [GBFS 2.3 specification](https://github.com/MobilityData/gbfs/blob/v2.3/gbfs.md#data-licensing) · [Mobility Database listing](https://mobilitydatabase.org/feeds/gbfs/gbfs-lyft_chi) · [MobilityData issue 910](https://github.com/MobilityData/gbfs/issues/910)

Divvy’s published data agreement restricts standalone redistribution. Its system-data page links the agreement in the trip-data section and lists the live station feed separately. Confirm the terms for historical GBFS snapshots with the publisher before serving those files publicly. [Divvy system-data page](https://divvybikes.com/system-data) · [Divvy Data License Agreement](https://divvybikes.com/data-license-agreement)
