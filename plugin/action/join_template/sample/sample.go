package sample

import _ "embed"

//go:embed go_panic.txt
var Panics string

//go:embed go_panic_nil_nodes.txt
var PanicsWithNilNodes string

//go:embed cs_exception.txt
var SharpException string

//go:embed go_data_race.txt
var GoDataRace string

//go:embed py_exception.txt
var PyException string

//go:embed sqlalchemy_exception.txt
var SqlAlchemyException string

//go:embed exception_group.txt
var ExceptionGroup string

//go:embed chained_exception.txt
var ChainedException string
