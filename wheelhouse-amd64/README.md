# Linux amd64 wheels

Populate this directory before an amd64 build:

```bash
python scripts/prepare-build-assets.py --arch amd64
```

The default ARM64 build continues to use the existing `wheelhouse/` directory.
