# macOS Release & Packaging Guide

This document covers building, signing, notarizing, distributing, and auto-updating **a2all** macOS DMG releases (`arm64`, `x86_64`, and `universal`).

## Download & Install

Every tagged release publishes three DMG images plus verification metadata:

| Artifact | Architecture | Recommended For |
| --- | --- | --- |
| `a2all-macos-arm64.dmg` | Apple Silicon (`arm64`) | M1, M2, M3, M4 Macs (smallest download) |
| `a2all-macos-x86_64.dmg` | Intel (`x86_64`) | Intel-based Macs |
| `a2all-macos-universal.dmg` | Universal (`arm64` + `x86_64`) | Mixed fleets or uncertain Mac architecture |
| `SHA256SUMS.txt` | Text checksum list | Verifying downloaded DMGs |
| `latest.json` | JSON update manifest | Automated version/asset discovery |
| `*.dmg.sha256` | Per-artifact checksum sidecar | Single-file verification |

### Installation Steps

1. Download the DMG matching your Mac from the [GitHub Releases](https://github.com/AldaniP/a2all/releases) page.
2. (Optional) Verify its SHA-256 checksum:
   ```bash
   shasum -a 256 -c a2all-macos-universal.dmg.sha256
   ```
3. Double-click the DMG and drag **a2all** into **Applications**.
4. Launch **a2all** from Applications or Spotlight.
5. Open **Settings** (`⌘4` or `⌘,`) to configure your provider API key, base URL, and default model (stored locally in `~/.a2all/provider.json`, never bundled into the DMG).

### Gatekeeper Note (Ad-Hoc / Unsigned Builds)

If a release is built without Apple Developer ID signing secrets, `scripts/build_macos.sh` applies an ad-hoc signature. On first launch, macOS Gatekeeper may display *"a2all cannot be opened because the developer cannot be verified"*. To allow it:

- Right-click **a2all.app** in **Applications** → click **Open** → confirm **Open**, **or**
- Open **System Settings → Privacy & Security** and click **Open Anyway**, **or**
- Run in Terminal:
  ```bash
  xattr -dr com.apple.quarantine /Applications/a2all.app
  ```

Releases built with Developer ID signing and notarization pass Gatekeeper automatically with no warning.

## Local Builds

Requires macOS 13.0+, Xcode Command Line Tools (`swiftc`, `iconutil`, `codesign`, `hdiutil`), Rust (`rustup`), and Python 3.

### Universal DMG (default)

```bash
./scripts/build_macos.sh
```

Produces `dist/a2all-macos-universal.dmg` and `dist/a2all-macos-universal.dmg.sha256`, containing universal binaries for all four executables:

- `Contents/MacOS/a2all` (native AppKit + WKWebView shell)
- `Contents/MacOS/a2all-engine` (RPC daemon & runtime)
- `Contents/MacOS/a2all-gui` (Axum HTTP/SSE backend + embedded SPA)
- `Contents/MacOS/a2all-cli` (thin JSON-RPC CLI client)

### Single-Architecture Builds

```bash
# Apple Silicon only
RUST_TARGET=aarch64-apple-darwin ./scripts/build_macos.sh

# Intel only
RUST_TARGET=x86_64-apple-darwin ./scripts/build_macos.sh
```

### Build Configuration Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `RUST_TARGET` | `universal2-apple-darwin` | `universal2-apple-darwin`, `aarch64-apple-darwin`, or `x86_64-apple-darwin` |
| `DMG_ARCH` | Derived from `RUST_TARGET` | Output filename suffix (`universal`, `arm64`, `x86_64`) |
| `SWIFT_TARGET` | Derived from `RUST_TARGET` | Swift compiler target triple (ignored in universal mode) |
| `MACOSX_DEPLOYMENT_TARGET` | `13.0` | Minimum macOS deployment version |
| `APP_VERSION` | Latest git tag (sans `v`) or `1.0.0` | `CFBundleShortVersionString` & `A2ALL_APP_VERSION` |
| `BUILD_NUMBER` | `1` | `CFBundleVersion` |
| `UPDATE_REPO` | `AldaniP/a2all` | Embedded `A2ALLUpdateRepo` queried by the auto-updater |
| `FIGMA_ICON_ICNS` | Unset | Optional prebuilt `.icns` input; takes precedence over `FIGMA_ICON_PNG` |
| `FIGMA_ICON_PNG` | Unset for local builds; set by GitHub workflows | PNG source used to generate the macOS iconset; GitHub builds use the Figma export |
| `REQUIRE_NOTARIZATION` | `0` | Set to `1` to fail the build if signing or notarization credentials are absent |

### Assets & Entitlements

- `assets/a2all-app-icon-figma.png` is the 4× PNG exported from Figma frame `6:199`. GitHub release and DMG smoke builds use this source directly and generate the macOS iconset/ICNS during each build. Keep the PNG committed so these builds use the checked-in Figma artwork.
- `macos/icon.svg` is a vector logo source; the build does not convert it into the app icon.
- `scripts/generate_macos_icon.py` is a zero-dependency Python 3 generator that produces the `660x400` `dmg-background.png` used by Finder layout staging and a fallback iconset for local builds without an explicit Figma icon.
- `macos/entitlements.plist` defines hardened-runtime entitlements (`allow-jit`, `allow-unsigned-executable-memory`, `disable-library-validation`, `network.client`, `network.server`, `files.user-selected.read-write`).

## Triggering a GitHub Release

Push a `v*` tag to run `.github/workflows/release-dmg.yml`:

```bash
git tag v1.1.0
git push origin v1.1.0
```

You can also trigger the workflow manually via **Actions → Release macOS DMG → Run workflow**. Supplying the optional `release_tag` input publishes the assets to that tag; leaving it empty builds and uploads the DMGs, `SHA256SUMS.txt`, and `latest.json` as workflow artifacts without creating a GitHub Release.

## Developer ID Signing & Notarization Secrets

To produce fully signed and notarized DMGs in GitHub Actions, configure the following repository secrets under **Settings → Secrets and variables → Actions**. Choose **either** App Store Connect API Key notarization (recommended) **or** Apple ID notarization.

| Secret | Required | Description |
| --- | --- | --- |
| `APPLE_CERTIFICATE_P12_BASE64` | For signing | Base64-encoded Developer ID Application `.p12` certificate (`base64 -i cert.p12 \| pbcopy`) |
| `APPLE_CERTIFICATE_PASSWORD` | For signing | Password protecting the `.p12` certificate |
| `APPLE_SIGNING_IDENTITY` | For signing | Exact identity name, e.g. `Developer ID Application: Your Name (TEAMID)` |
| `APPLE_NOTARY_KEY_BASE64` | API Key mode | Base64-encoded App Store Connect `.p8` key (`AuthKey_XXXXXX.p8`) |
| `APPLE_NOTARY_KEY_ID` | API Key mode | 10-character Key ID from App Store Connect |
| `APPLE_NOTARY_ISSUER` | API Key mode | Issuer UUID from App Store Connect |
| `APPLE_ID` | Apple ID mode | Apple Developer account email |
| `APPLE_APP_PASSWORD` | Apple ID mode | App-specific password generated at `appleid.apple.com` |
| `APPLE_TEAM_ID` | Apple ID mode | 10-character Apple Developer Team ID |

When these secrets are omitted, the workflow logs a warning, builds ad-hoc signed verified DMGs, and still publishes all release assets cleanly. Temporary keychains, `.p12` certificates, and `.p8` keys are always removed in an `if: always()` cleanup step.

For local notarization, export `APPLE_SIGNING_IDENTITY` along with either (`APPLE_NOTARY_KEY_PATH`, `APPLE_NOTARY_KEY_ID`, `APPLE_NOTARY_ISSUER`) or (`APPLE_ID`, `APPLE_APP_PASSWORD`, `APPLE_TEAM_ID`), and optionally set `REQUIRE_NOTARIZATION=1`.

## Auto-Update Behavior & Manifests

The native macOS shell checks `https://api.github.com/repos/<A2ALLUpdateRepo>/releases/latest` (default `AldaniP/a2all`):

- **Automatic check on launch**: Runs silently ~3 seconds after startup when `UserDefaults` key `a2all.autoUpdateCheck` is `true` (default). If a newer SemVer release is found, a tray menu item (`Update Available: <tag>`) appears and `window.a2allHost?.dispatch('update-available', ...)` is emitted to the SPA without popping a blocking dialog.
- **Manual check**: Trigger via **a2all → Check for Updates…**, **Help → Check for Updates…**, the status bar tray, or Settings.
- **Asset selection**:
  - Apple Silicon (`arm64`) prefers `a2all-macos-arm64.dmg`, falling back to `a2all-macos-universal.dmg`.
  - Intel (`x86_64`) prefers `a2all-macos-x86_64.dmg`, falling back to `a2all-macos-universal.dmg`.
- **Integrity verification**: When downloading an update, the app streams the DMG through `CryptoKit.SHA256` and compares the digest against `SHA256SUMS.txt` on the release before saving it to `~/Downloads` and opening it. Mismatched downloads are deleted immediately.

### `SHA256SUMS.txt` Format

```text
<64-char-lowercase-hex>  a2all-macos-arm64.dmg
<64-char-lowercase-hex>  a2all-macos-x86_64.dmg
<64-char-lowercase-hex>  a2all-macos-universal.dmg
```

### `latest.json` Format

```json
{
  "version": "1.1.0",
  "tag": "v1.1.0",
  "published_at": "2026-12-30T16:00:00Z",
  "release_url": "https://github.com/AldaniP/a2all/releases/tag/v1.1.0",
  "assets": {
    "arm64": {
      "filename": "a2all-macos-arm64.dmg",
      "size_bytes": 12345678,
      "sha256": "<hex>",
      "download_url": "https://github.com/AldaniP/a2all/releases/download/v1.1.0/a2all-macos-arm64.dmg"
    },
    "x86_64": { "...": "..." },
    "universal": { "...": "..." }
  }
}
```

## Troubleshooting

- **Backend fails to start**: Use **Backend → Open Logs Folder** (or inspect `~/.a2all/engine.log` and `~/.a2all/gui.log`), then choose **Backend → Restart Engine & GUI**. You can also run **Backend → Copy Diagnostics** to copy non-secret runtime metadata and log tails.
- **Finder layout warning in headless CI**: `osascript` Finder styling requires a GUI session and occasionally fails on headless macOS runners. `build_macos.sh` treats it as best-effort and still creates a valid compressed DMG with all binaries and the `Applications` symlink.
- **Verification fails on `a2all-cli` missing**: Ensure `cargo build` passes `--bins` for `-p a2all-engine`, because `a2all-cli` is a secondary binary target inside the `a2all-engine` crate.
- **Notarization rejected**: Inspect logs with `xcrun notarytool log <submission-id> --key <AuthKey.p8> --key-id <ID> --issuer <ISSUER>`. Ensure every Mach-O binary (`a2all`, `a2all-engine`, `a2all-gui`, `a2all-cli`) was signed with `--options runtime --timestamp`.
- **Disable automatic update checks**:
  ```bash
  defaults write com.a2all.app a2all.autoUpdateCheck -bool false
  ```
