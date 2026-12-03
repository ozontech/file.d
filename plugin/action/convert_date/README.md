# Date convert plugin
It converts field date/time data to different format.

### Config params
**`field`** *`cfg.FieldSelector`* *`default=time`* 

The event field name which contains date information.

<br>

**`source_formats`** *`[]string`* *`default=rfc3339nano,rfc3339`* 

List of date formats to parse a field. Can be specified as a datetime layout in Go [time.Parse](https://pkg.go.dev/time#Parse) format or by alias.
List of available datetime format aliases can be found [here](/pipeline/README.md#datetime-parse-formats).

<br>

**`fallback_source_time_zone`** *`string`* *`default=UTC`* 

Fallback timezone for source formats that doesn't support timezone. Applied only when a parsed format carries no timezone info.
Example with default `UTC`: input `2022/02/07 13:06:14` → output `2022-02-07T13:06:14Z`.
Example with `Europe/Berlin`: input `2022/02/07 14:06:14` → output `2022-02-07T13:06:14Z` (same instant).
Available timezone names are listed in the [IANA time zone database](https://en.wikipedia.org/wiki/List_of_tz_database_time_zones).

<br>

**`target_format`** *`string`* *`default=unixtime`* 

Date format to convert to. Can be specified as a datetime layout in Go [time.Parse](https://pkg.go.dev/time#Parse) format or by alias.
List of available datetime format aliases can be found [here](/pipeline/README.md#datetime-parse-formats).
Output will be always in UTC time zone.

<br>

**`remove_on_fail`** *`bool`* *`default=false`* 

Remove field if conversion fails.

<br>


<br>*Generated using [__insane-doc__](https://github.com/vitkovskii/insane-doc)*