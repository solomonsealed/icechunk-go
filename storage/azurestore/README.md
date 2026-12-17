# Azure Blob Storage for Icechunk

`storage/azurestore` implements Icechunk storage using the Azure Blob SDK.
The backend supports conditional writes and reads with blob ETags, native
copies, and modification times. Set `icechunk.StorageSettings.StorageClass`
and `ChunksStorageClass` to Azure access tiers such as `Hot` or `Cool` if
the container default is unsuitable.

The storage account and container must already exist. With no credential
fields set, `New` uses Azure's default credential chain, which can use
environment, workload identity, managed identity or local Azure CLI
credentials. Grant the identity blob data access to the container.
[Azure Blob Storage client quickstart](https://learn.microsoft.com/en-us/azure/storage/blobs/storage-quickstart-blobs-go)

```go
import (
    icechunk "github.com/solomonsealed/icechunk-go"
    "github.com/solomonsealed/icechunk-go/storage/azurestore"
)

store, err := azurestore.New(azurestore.Config{
    Account:   "myaccount",
    Container: "data",
    Prefix:    "repos/weather",
}, nil)
if err != nil {
    return err
}
repo, err := icechunk.Open(ctx, store, nil)
```

For explicit credentials, set `AccessKey`, `SASToken`, `BearerToken` or
`Anonymous`. For a custom Azure credential or client, use `NewWithClient`.

## Tests

Run `go test -race ./...` from `storage/azurestore`. With Azurite running,
set `ICECHUNK_AZURITE_ENDPOINT=http://127.0.0.1:10000/devstoreaccount1`
to include the storage contract and repository tests. The tests use
Azurite's public development account and create temporary containers.
For Azurite 3.38.0, use `--skipApiVersionCheck` because the SDK sends a
newer service version.
