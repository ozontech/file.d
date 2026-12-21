# Modify plugin
It modifies the content for a field or add new field. It works only with strings.
You can provide an unlimited number of config parameters. Each parameter handled as `cfg.FieldSelector`:`cfg.Substitution`.
When `_skip_empty` is set to `true`, the field won't be modified/added in the case of field value is empty.

> Note: When used to add new nested fields, each child field is added step by step, which can cause performance issues.

**Example:**
```yaml
pipelines:
  example_pipeline:
    ...
    actions:
    - type: modify
      my_object.field.subfield: value is ${another_object.value}.
    ...
```

The resulting event could look like:
```
{
  "my_object": {
    "field": {
      "subfield":"value is 666."
    }
  },
  "another_object": {
    "value": 666
  }
```

## Filters
Sometimes it is required to extract certain data from fields and for that purpose filter chains were added.
Filters are added one after another using pipe '|' symbol and they are applied to the last value in the chain.

For example, in expression `${field|re("(test-pod-\w+)",-1,[1],",")|re("test-pod-(\w+)",-1,[1],",")}` first the value of 'field' is retrieved,
then the data extracted using first regular expression and formed into a new string, then the second regular expression is applied
and its result is formed into a value to be put in modified field.

Currently available filters are:

+ `regex filter` - `re(regex string, limit int, groups []int, separator string[, emptyOnNotMatched bool])`, filters data using `regex`, extracts `limit` occurrences,
takes regex groups listed in `groups` list, and if there are more than one extracted element concatenates result using `separator`.
Negative value of `limit` means all occurrences are extracted, `limit` 0 means no occurrences are extracted, `limit` greater than 0 means
at most `limit` occurrences are extracted.
Optional flag `emptyOnNotMatched` allows to returns empty string if no matches occurred for regex.

+ `trim filter` - `trim(mode string, cutset string)`, trims data by the `cutset` substring. Available modes are `all` - trim both sides,
`left` - trim only left, `right` - trim only right.
`cutset` must not be empty. An empty `cutset` causes a configuration parsing error.

+ `trim-to filter` - `trim_to(mode string, cutset string[, includeCutset bool])`, trims data to `cutset` substring. Available modes are `all` - trim both sides, `left` - trim only left, `right` - trim only right.
`cutset` must not be empty. An empty `cutset` causes a configuration parsing error.
Optional flag `includeCutset` allows to trim `cutset` itself.
The complete matched substring is preserved, including multi-byte and Unicode delimiters.
The `left` mode trims before the first occurrence, `right` trims after the last occurrence, and `all` applies both.
If no match is found, the input is unchanged.

+ `cut filter` - `cut(mode string, count int)`, cut `count` data bytes.
Available modes are `first` - cut first `count` bytes, `last` - cut last `count` bytes.

+ `split_join filter` - `split_join(mode string, delimiter string[, itemSeparator string])` keeps the text on one side of a delimiter.
`before` and `after` use the first occurrence. `before_last` and `after_last` use the last one.
The filter excludes the matched delimiter and returns an empty string if it is missing.
Both `delimiter` and `itemSeparator` are non-empty literal strings.
Without `itemSeparator`, the filter preserves whitespace in the selected text.

  With `itemSeparator`, the filter splits the field into items and trims leading and trailing whitespace from both parts of each item.
  It joins the selected parts with the same separator in their original order.
  If any item lacks the delimiter or either part is empty after trimming, the entire result is empty.
  The filter treats the parts as text and preserves values such as `02` and `x`.
  Consecutive steps with the same item separator run in one pass unless the separator can overlap itself, as in `;;`.

+ `replace filter` - `replace(old string, new string, count int)`, replaces the first `count` non-overlapping instances of `old` by `new`.
If `count < 0`, there is no limit on the number of replacements.

+ `replace_all filter` - `replace_all(old string, new string)`, replaces all non-overlapping instances of `old` by `new`.
Shortcut for `replace(old, new, -1)`.

### Examples

**Example re #1**

Data: `{"message":"info: something happened"}`

Substitution: `level: ${message|re("(\w+):.*",-1,[1],",")}`

Result: `{"message":"info: something happened","level":"info"}`

**Example re #2**

Data: `{"message":"re1 re2 re3 re4"}`

Substitution: `extracted: ${message|re("(re\d+)",2,[1],",")}`

Result: `{"message":"re1 re2 re3 re4","extracted":"re1,re2"}`

**Example re #3**

Data: `{"message":"service=service-test-1 exec took 200ms"}`

Substitution: `took: ${message|re("service=([A-Za-z0-9_\-]+) exec took (\d+\.?\d*(?:ms|s|m|h))",-1,[2],",")}`

Result: `{"message":"service=service-test-1 exec took 200ms","took":"200ms"}`

**Example re #4**

Data: `{"message":"message without matching re"}`

Substitution: `extracted: ${message|re("test",1,[1],",",true)}`

Result: `{"message":"message without matching re","extracted":""}`

**Example trim**

Data: `{"message":"{\"service\":\"service-test-1\",\"took\":\"200ms\"}\n"}`

Substitution: `message: ${message|trim("right","\n")}`

Result: `{"message":"{\"service\":\"service-test-1\",\"took\":\"200ms\"}"}`

**Example trim-to**

Data: `{"message":"some data {\"service\":\"service-test-1\",\"took\":\"200ms\"} some data"}`

Substitution: `message: ${message|trim_to("left","{")|trim_to("right","}")}`

Result: `{"message":"{\"service\":\"service-test-1\",\"took\":\"200ms\"}"}`

**Example trim-to with `includeCutset` flag**

Data: `{"message":"prefix |data| suffix"}`

Substitution: `message: ${message|trim_to("all","|",true)}`

Result: `{"message":"data"}`

**Example trim-to: multi-byte delimiter**

Data: `{"message":"first END second END trailing"}`

Substitution: `message: ${message|trim_to("right","END")}`

Result: `{"message":"first END second END"}`

**Example trim-to: both sides**

Data: `{"message":"leading END message END trailing"}`

Substitution: `message: ${message|trim_to("all","END")}`

Result: `{"message":"END message END"}`

**Example trim-to: Unicode delimiter**

Data: `{"message":"hello界 trailing"}`

Substitution: `message: ${message|trim_to("right","界")}`

Result: `{"message":"hello界"}`

**Example cut #1**

Data: `{"message":"some looooooooooooong data"}`

Substitution: `message: ${message|cut("first",10)}`

Result: `{"message":"some loooo"}`

**Example cut #2**

Data: `{"message":"some looooooooooooong data"}`

Substitution: `message: ${message|cut("last",5)}`

Result: `{"message":" data"}`

**Example split_join on a single value**

For `{"path":"team/api/v2"}`, `${path|split_join("before", "/")}` returns `team`.
Changing the mode selects a different part of the path.

| Mode | Result |
| --- | --- |
| `before` | `team` |
| `after` | `api/v2` |
| `before_last` | `team/api` |
| `after_last` | `v2` |

**Example split_join on a list**

Given `{"request":"partitionSizes=[orders-02=4, user-events-x=foo]"}`, the first two filters extract the text between the brackets.
The next two filters take the key before `=` and keep the text after its last `-` for each item.

```yaml
- type: modify
  _skip_empty: "true"
  partition: '${request|split_join("after", "partitionSizes=[")|split_join("before", "]")|split_join("before", "=", ",")|split_join("after_last", "-", ",")}'
```

This adds `"partition":"02,x"`. For `partitionSizes=[orders-02=4,bad=3]`, the second key lacks a hyphen,
so the result is empty and `_skip_empty` leaves `partition` unchanged.

**Example replace #1**

Data: `{"message":"old old old"}`

Substitution: `message: ${message|replace("old","new",2)}`

Result: `{"message":"new new old"}`

**Example replace #2**

Data: `{"message":"old old old"}`

Substitution: `message: ${message|replace("old","new",-1)}`

Result: `{"message":"new new new"}`

**Example replace #3**

Data: `{"message":"some hidden data"}`

Substitution: `message: ${message|replace("hidden","",-1)}`

Result: `{"message":"some  data"}`

**Example replace_all #1**

Data: `{"message":"old old old"}`

Substitution: `message: ${message|replace_all("old","new")}`

Result: `{"message":"new new new"}`

**Example replace_all #2**

Data: `{"message":"some hidden data and other hidden data"}`

Substitution: `message: ${message|replace_all("hidden","")}`

Result: `{"message":"some  data and other  data"}`

<br>*Generated using [__insane-doc__](https://github.com/vitkovskii/insane-doc)*