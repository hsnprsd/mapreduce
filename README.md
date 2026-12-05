# mapreduce

A local Go implementation of MapReduce with generic mapper, combiner, reducer,
and serialization interfaces.

## Run the word-count example

Requires Go 1.18 or later. From the repository root:

```sh
mkdir -p input output
printf 'hello world\nhello world\n' > input/example.txt
go run ./examples/wordcount
cat output/part-*
```

The example reads `input/*.txt`, splits each line on spaces, and writes
newline-delimited JSON key/value records across eight files in `output/`.
Output order and partition assignment should not be relied on. It also writes
`cpu.pprof` and `allocs.pprof` in the current directory.
Because the example splits on literal spaces and processes trailing empty lines,
it may also count an empty-string key.

## How it works

`MapReduce.Execute` discovers input files using a glob, runs one map task per
file, combines and partitions intermediate records, then runs one reduce task
per partition. Configure the reader, mapper, combiner, reducer, number of
partitions (`R`), and writer as shown in `examples/wordcount/wordcount.go`.

This implementation runs locally using goroutines; distributed execution and
lower memory usage are listed as future work in [TODO.md](TODO.md).

## Test

```sh
go test ./...
```
