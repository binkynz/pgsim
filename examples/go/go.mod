module github.com/binkynz/pgsim/examples/go

go 1.22

replace github.com/binkynz/pgsim/sdks/go => ../../sdks/go

require (
	github.com/binkynz/pgsim/sdks/go v0.0.0
	github.com/jackc/pgx/v5 v5.7.2
)

require (
	github.com/jackc/pgpassfile v1.0.0 // indirect
	github.com/jackc/pgservicefile v0.0.0-20240606120523-5a60cdf6a761 // indirect
	golang.org/x/crypto v0.31.0 // indirect
	golang.org/x/text v0.21.0 // indirect
)
