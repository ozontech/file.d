# File output
It sends event batches into files.

### Config params
**`target_file`** *`string`* *`default=/var/log/file-d.log`* 

File path to write events to.
Until it's sealed up, the file is named with its creation unix time:
`/var/log/file-d.log` -> `/var/log/1893445200_file-d.log`

The path may contain `${field}` and `%y`, `%m`, `%d`.
For example, if `target_file` is `/var/log/%y/%m/%d/${host}/file-d.log` file will be `/var/log/2006/01/02/host1/1893445200_file-d.log`
Use only trusted or validated event fields in `target_file`. The plugin doesn't check field values for path traversal.
Use a distinct `target_file` for each pipeline, plugins don't synchronize writes and rotation,
so pipelines sharing a file will seal and overwrite each other's data.

<br>

**`retention_interval`** *`cfg.Duration`* *`default=1h`* 

How long to write a file before sealing it up.

<br>

**`compression`** *`string`* *`default=none`* *`options=none|gzip|zstd|lz4`* 

Compressed files format.

<br>

**`compression_level`** *`string`* *`default=fast`* *`options=fast|default|slow`* 

Compression level. Ignored if `compression` is `none`.

<br>

**`time_field`** *`cfg.FieldSelector`* *`default=timestamp`* 

Event field to take the date from for `%y`, `%m`, `%d` in `target_file`.
The value is parsed with `time_layout`. If the field is missing or its value can't be parsed, the current time is used.

<br>

**`time_layout`** *`string`* *`default=01-02-2006_15:04:05`* 

Time layout is added to targetFile after sealing up. Determines result file name.
It is also used to parse the `time_field` value.

<br>

**`workers_count`** *`cfg.Expression`* *`default=gomaxprocs*4`* 

How much workers will be instantiated to send batches.

<br>

**`batch_size`** *`cfg.Expression`* *`default=capacity/4`* 

Maximum quantity of events to pack into one batch.

<br>

**`batch_size_bytes`** *`cfg.Expression`* *`default=0`* 

A minimum size of events in a batch to send.
If both batch_size and batch_size_bytes are set, they will work together.

<br>

**`batch_flush_timeout`** *`cfg.Duration`* *`default=1s`* 

After this timeout batch will be sent even if batch isn't completed.

<br>

**`file_mode`** *`cfg.Base8`* *`default=0666`* 

File mode for log files

<br>

**`fatal_on_failed_write`** *`bool`* *`default=true`* 

After a write error, fall with a non-zero exit code or skip the batch.

<br>

**`max_files`** *`int`* *`default=16384`* 

The max amount of opened files for dynamic paths. Zero disables the limit.
When `max_files` is exceeded, the plugin seals the file with the earliest rotation time before opening a new path.
Also, it checks your system's file descriptors limit: `ulimit -n`.

<br>

**`seal_idx_ttl`** *`cfg.Duration`* *`default=0s`* 

How long to keep file indexes for inactive paths. Zero disables cleanup.

<br>


<br>*Generated using [__insane-doc__](https://github.com/vitkovskii/insane-doc)*