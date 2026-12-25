module github.com/solomonsealed/icechunk-go/examples/exergy-zarr

go 1.26

require (
	github.com/exergy-dev/zarr-go v0.1.0
	github.com/solomonsealed/icechunk-go v0.3.0
	github.com/solomonsealed/zarr-go v0.3.2-0.20261225073129-424ccd5214f3
)

require (
	github.com/google/flatbuffers v25.12.19+incompatible // indirect
	github.com/klauspost/compress v1.20.5 // indirect
	github.com/ulikunitz/xz v0.5.18 // indirect
	golang.org/x/sys v0.47.0 // indirect
)

replace github.com/solomonsealed/icechunk-go => ../..
