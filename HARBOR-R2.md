# Harbor registry image with R2 multipart support

This experimental branch starts at upstream Distribution v3.1.2 commit `3220848f15d9279c66a41aa0a257469e6aede1e9`. The next three commits apply the R2 checkpoint upload, Harbor Helm Redis compatibility, and Harbor diagnostic security patches used by the `3.1.2-harbor-r2.4` image. The recovery test in this branch was previously supplied separately by the lab build.

The original image was tested with Harbor 2.15.4 and Helm chart 1.19.4. See the [lab repository](https://github.com/AlphaBravoCompany/harbor-next-r2-b2-test) for the image packaging, exact build inputs, test evidence, Helm settings, and the Harbor fork compatibility map. The tested image is experimental; no claim of complete compatibility or security parity is made.

Drain or cancel in-flight uploads before switching between this registry and the stock registry: their upload checkpoints are incompatible. Concurrent writers to the same upload ID and all failure modes have not been proven safe. Track upstream Distribution and Harbor security updates independently.

Run the focused checks with:

```sh
go test ./registry/storage/driver/s3-aws -run '^(TestR2(CrashRecovery|Checkpoint|LostFinal)|TestHarbor)' -count=1
go test ./registry/handlers -run '^(TestBlobUploadResponseRejectsCheckpointFailure|TestHarbor)' -count=1
go test ./configuration -run '^TestHarborRedis' -count=1
go test ./notifications ./registry/auth/htpasswd -count=1
```

The Redis ACL integration test requires `redis-server` on `PATH` and is skipped if it is absent. Use the lab's image build instructions to reproduce the tested image; a newly built binary or image has its own identity and must be validated separately.
