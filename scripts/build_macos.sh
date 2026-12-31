#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

RUST_TARGET="${RUST_TARGET:-universal2-apple-darwin}"
case "$RUST_TARGET" in
  universal2-apple-darwin)
    DEFAULT_DMG_ARCH="universal"
    DEFAULT_SWIFT_TARGET="universal"
    ;;
  aarch64-apple-darwin)
    DEFAULT_DMG_ARCH="arm64"
    DEFAULT_SWIFT_TARGET="arm64-apple-macosx13.0"
    ;;
  x86_64-apple-darwin)
    DEFAULT_DMG_ARCH="x86_64"
    DEFAULT_SWIFT_TARGET="x86_64-apple-macosx13.0"
    ;;
  *)
    DEFAULT_DMG_ARCH="${RUST_TARGET}"
    DEFAULT_SWIFT_TARGET="arm64-apple-macosx13.0"
    ;;
esac

DMG_ARCH="${DMG_ARCH:-$DEFAULT_DMG_ARCH}"
SWIFT_TARGET="${SWIFT_TARGET:-$DEFAULT_SWIFT_TARGET}"
MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-13.0}"
export MACOSX_DEPLOYMENT_TARGET

if [[ -z "${APP_VERSION:-}" ]]; then
  if RAW_TAG="$(git describe --tags --abbrev=0 2>/dev/null)" && [[ -n "$RAW_TAG" ]]; then
    APP_VERSION="${RAW_TAG#v}"
    APP_VERSION="${APP_VERSION#V}"
  else
    APP_VERSION="1.0.0"
  fi
fi
BUILD_NUMBER="${BUILD_NUMBER:-1}"
UPDATE_REPO="${UPDATE_REPO:-AldaniP/a2all}"
REQUIRE_NOTARIZATION="${REQUIRE_NOTARIZATION:-0}"

APP_NAME="a2all"
BUILD_DIR="$ROOT_DIR/build"
APP_DIR="$BUILD_DIR/${APP_NAME}.app"
ASSETS_DIR="$BUILD_DIR/assets"
DMG_STAGE="$BUILD_DIR/dmg"
DIST_DIR="$ROOT_DIR/dist"
DMG_PATH="$DIST_DIR/a2all-macos-${DMG_ARCH}.dmg"
TEMP_DMG="$BUILD_DIR/${APP_NAME}-temp-${DMG_ARCH}.dmg"
RW_MOUNT=""
VERIFY_MOUNT=""
ENTITLEMENTS_PATH="$ROOT_DIR/macos/entitlements.plist"

cleanup() {
  local exit_code=$?
  if [[ -n "$RW_MOUNT" ]] && mount | grep -q " on ${RW_MOUNT} "; then
    hdiutil detach "$RW_MOUNT" -quiet >/dev/null 2>&1 || hdiutil detach "$RW_MOUNT" -force -quiet >/dev/null 2>&1 || true
  fi
  if [[ -n "$VERIFY_MOUNT" ]] && mount | grep -q " on ${VERIFY_MOUNT} "; then
    hdiutil detach "$VERIFY_MOUNT" -quiet >/dev/null 2>&1 || hdiutil detach "$VERIFY_MOUNT" -force -quiet >/dev/null 2>&1 || true
  fi
  if [[ -n "$RW_MOUNT" ]] && [[ -d "$RW_MOUNT" ]]; then
    rmdir "$RW_MOUNT" >/dev/null 2>&1 || true
  fi
  if [[ -n "$VERIFY_MOUNT" ]] && [[ -d "$VERIFY_MOUNT" ]]; then
    rmdir "$VERIFY_MOUNT" >/dev/null 2>&1 || true
  fi
  rm -f "$TEMP_DMG"
  return "$exit_code"
}
trap cleanup EXIT

xml_escape() {
  local s="$1"
  s="${s//&/&amp;}"
  s="${s//</&lt;}"
  s="${s//>/&gt;}"
  s="${s//\"/&quot;}"
  printf '%s' "$s"
}

if [[ -n "${FIGMA_ICON_ICNS:-}" && ! -s "$FIGMA_ICON_ICNS" ]]; then
  echo "error: FIGMA_ICON_ICNS is missing or empty: $FIGMA_ICON_ICNS" >&2
  exit 1
fi
if [[ -n "${FIGMA_ICON_PNG:-}" && ! -s "$FIGMA_ICON_PNG" ]]; then
  echo "error: FIGMA_ICON_PNG is missing or empty: $FIGMA_ICON_PNG" >&2
  exit 1
fi

echo "==> Building a2all ${APP_VERSION} (build ${BUILD_NUMBER}) for ${RUST_TARGET} [arch=${DMG_ARCH}]"
rm -rf "$BUILD_DIR" "$DIST_DIR"
mkdir -p "$APP_DIR/Contents/MacOS" "$APP_DIR/Contents/Resources" "$ASSETS_DIR" "$DIST_DIR"

# 1. Build Rust binaries (a2all-engine, a2all-cli, a2all-gui)
if [[ "$RUST_TARGET" == "universal2-apple-darwin" ]]; then
  rustup target add x86_64-apple-darwin aarch64-apple-darwin
  cargo build --release --target x86_64-apple-darwin -p a2all-engine -p a2all-gui --bins
  cargo build --release --target aarch64-apple-darwin -p a2all-engine -p a2all-gui --bins

  for bin in a2all-engine a2all-gui a2all-cli; do
    lipo -create \
      "target/x86_64-apple-darwin/release/${bin}" \
      "target/aarch64-apple-darwin/release/${bin}" \
      -output "$APP_DIR/Contents/MacOS/${bin}"
  done
else
  rustup target add "$RUST_TARGET"
  cargo build --release --target "$RUST_TARGET" -p a2all-engine -p a2all-gui --bins
  BIN_DIR="target/${RUST_TARGET}/release"
  for bin in a2all-engine a2all-gui a2all-cli; do
    cp "${BIN_DIR}/${bin}" "$APP_DIR/Contents/MacOS/${bin}"
  done
fi

chmod +x \
  "$APP_DIR/Contents/MacOS/a2all-engine" \
  "$APP_DIR/Contents/MacOS/a2all-gui" \
  "$APP_DIR/Contents/MacOS/a2all-cli"

# 2. Build native macOS AppKit/WKWebView host binary
if [[ "$RUST_TARGET" == "universal2-apple-darwin" ]]; then
  swiftc -parse-as-library -O -target x86_64-apple-macosx13.0 \
    macos/a2all.swift -o "$BUILD_DIR/a2all-x86_64"
  swiftc -parse-as-library -O -target arm64-apple-macosx13.0 \
    macos/a2all.swift -o "$BUILD_DIR/a2all-arm64"
  lipo -create \
    "$BUILD_DIR/a2all-x86_64" \
    "$BUILD_DIR/a2all-arm64" \
    -output "$APP_DIR/Contents/MacOS/a2all"
else
  swiftc -parse-as-library -O -target "$SWIFT_TARGET" \
    macos/a2all.swift -o "$APP_DIR/Contents/MacOS/a2all"
fi
chmod +x "$APP_DIR/Contents/MacOS/a2all"

# 3. Generate app iconset (.icns) and DMG installer background
echo "==> Generating macOS iconset and DMG background assets"
python3 "$ROOT_DIR/scripts/generate_macos_icon.py" --out "$ASSETS_DIR"
if [[ -n "${FIGMA_ICON_ICNS:-}" ]]; then
  echo "==> Using Figma app icon ICNS: $FIGMA_ICON_ICNS"
  cp "$FIGMA_ICON_ICNS" "$APP_DIR/Contents/Resources/AppIcon.icns"
elif [[ -n "${FIGMA_ICON_PNG:-}" ]]; then
  echo "==> Generating iconset from Figma export: $FIGMA_ICON_PNG"
  rm -rf "$ASSETS_DIR/a2all.iconset"
  mkdir -p "$ASSETS_DIR/a2all.iconset"
  sips -z 16 16 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_16x16.png" >/dev/null
  sips -z 32 32 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_16x16@2x.png" >/dev/null
  sips -z 32 32 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_32x32.png" >/dev/null
  sips -z 64 64 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_32x32@2x.png" >/dev/null
  sips -z 128 128 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_128x128.png" >/dev/null
  sips -z 256 256 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_128x128@2x.png" >/dev/null
  sips -z 256 256 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_256x256.png" >/dev/null
  sips -z 512 512 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_256x256@2x.png" >/dev/null
  sips -z 512 512 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_512x512.png" >/dev/null
  sips -z 1024 1024 "$FIGMA_ICON_PNG" --out "$ASSETS_DIR/a2all.iconset/icon_512x512@2x.png" >/dev/null
  iconutil -c icns "$ASSETS_DIR/a2all.iconset" -o "$APP_DIR/Contents/Resources/AppIcon.icns"
else
  iconutil -c icns "$ASSETS_DIR/a2all.iconset" -o "$APP_DIR/Contents/Resources/AppIcon.icns"
fi

# 4. Write Info.plist
SAFE_VERSION="$(xml_escape "$APP_VERSION")"
SAFE_BUILD="$(xml_escape "$BUILD_NUMBER")"
SAFE_REPO="$(xml_escape "$UPDATE_REPO")"

cat > "$APP_DIR/Contents/Info.plist" <<PLIST
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleExecutable</key><string>a2all</string>
  <key>CFBundleIdentifier</key><string>com.a2all.app</string>
  <key>CFBundleName</key><string>a2all</string>
  <key>CFBundleDisplayName</key><string>a2all</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleIconFile</key><string>AppIcon</string>
  <key>CFBundleShortVersionString</key><string>${SAFE_VERSION}</string>
  <key>CFBundleVersion</key><string>${SAFE_BUILD}</string>
  <key>LSMinimumSystemVersion</key><string>13.0</string>
  <key>LSApplicationCategoryType</key><string>public.app-category.developer-tools</string>
  <key>NSHighResolutionCapable</key><true/>
  <key>NSPrincipalClass</key><string>NSApplication</string>
  <key>A2ALLUpdateRepo</key><string>${SAFE_REPO}</string>
  <key>NSAppTransportSecurity</key>
  <dict>
    <key>NSAllowsLocalNetworking</key><true/>
  </dict>
</dict>
</plist>
PLIST

# 5. Code signing (Developer ID hardened runtime or ad-hoc fallback)
if [[ -n "${APPLE_SIGNING_IDENTITY:-}" ]]; then
  echo "==> Signing app bundle with identity: ${APPLE_SIGNING_IDENTITY}"
  for bin in a2all-engine a2all-gui a2all-cli a2all; do
    codesign --force --options runtime --timestamp \
      --entitlements "$ENTITLEMENTS_PATH" \
      --sign "$APPLE_SIGNING_IDENTITY" \
      "$APP_DIR/Contents/MacOS/${bin}"
  done
  codesign --force --options runtime --timestamp \
    --entitlements "$ENTITLEMENTS_PATH" \
    --sign "$APPLE_SIGNING_IDENTITY" \
    "$APP_DIR"
  codesign --verify --deep --strict --verbose=2 "$APP_DIR"
else
  if [[ "$REQUIRE_NOTARIZATION" == "1" ]]; then
    echo "error: REQUIRE_NOTARIZATION=1 but APPLE_SIGNING_IDENTITY is not set" >&2
    exit 1
  fi
  echo "warning: APPLE_SIGNING_IDENTITY not set; applying ad-hoc signature (Gatekeeper will warn on first launch)"
  codesign --force --deep --sign - "$APP_DIR"
fi

# 6. Stage DMG contents and build polished compressed UDZO image
echo "==> Staging DMG contents"
mkdir -p "$DMG_STAGE/.background"
cp -R "$APP_DIR" "$DMG_STAGE/"
ln -s /Applications "$DMG_STAGE/Applications"
cp "$ASSETS_DIR/dmg-background.png" "$DMG_STAGE/.background/dmg-background.png"
cp "$APP_DIR/Contents/Resources/AppIcon.icns" "$DMG_STAGE/.VolumeIcon.icns"

hdiutil create -volname "a2all" -srcfolder "$DMG_STAGE" -ov -format UDRW -fs HFS+ "$TEMP_DMG"

RW_MOUNT="$(mktemp -d "${TMPDIR:-/tmp}/a2all-rw.XXXXXX")"
hdiutil attach -nobrowse -readwrite -noverify -mountpoint "$RW_MOUNT" "$TEMP_DMG" >/dev/null

if command -v SetFile >/dev/null 2>&1; then
  SetFile -a C "$RW_MOUNT" || true
  SetFile -a V "$RW_MOUNT/.background" || true
  SetFile -a V "$RW_MOUNT/.VolumeIcon.icns" || true
fi

# Apply Finder window layout on a best-effort basis (skip on headless CI unless opted in).
if [[ "${CI:-}" != "true" || "${A2ALL_DMG_FINDER_LAYOUT:-0}" == "1" ]]; then
  if osascript <<APPLESCRIPT
tell application "Finder"
  tell disk "a2all"
    open
    set current view of container window to icon view
    set toolbar visible of container window to false
    set statusbar visible of container window to false
    set the bounds of container window to {100, 100, 760, 500}
    set viewOptions to the icon view options of container window
    set arrangement of viewOptions to not arranged
    set icon size of viewOptions to 112
    set background picture of viewOptions to file ".background:dmg-background.png"
    set position of item "a2all.app" of container window to {175, 195}
    set position of item "Applications" of container window to {485, 195}
    close
    open
    update without registering applications
    delay 2
  end tell
end tell
APPLESCRIPT
  then
    echo "==> Applied Finder DMG layout"
  else
    echo "warning: Finder layout AppleScript skipped or failed in this environment; continuing with default layout"
  fi
else
  echo "info: skipping Finder DMG layout AppleScript in CI"
fi

sync
hdiutil detach "$RW_MOUNT" -quiet || hdiutil detach "$RW_MOUNT" -force -quiet
rmdir "$RW_MOUNT" || true
RW_MOUNT=""

echo "==> Compressing final DMG: ${DMG_PATH}"
hdiutil convert "$TEMP_DMG" -format UDZO -imagekey zlib-level=9 -ov -o "$DMG_PATH"
rm -f "$TEMP_DMG"

if [[ -n "${APPLE_SIGNING_IDENTITY:-}" ]]; then
  echo "==> Signing DMG"
  codesign --force --timestamp --sign "$APPLE_SIGNING_IDENTITY" "$DMG_PATH"
fi

# 7. Optional notarization and stapling
HAS_KEY_NOTARY=0
HAS_APPLE_ID_NOTARY=0
if [[ -n "${APPLE_NOTARY_KEY_PATH:-}" && -f "${APPLE_NOTARY_KEY_PATH}" && -n "${APPLE_NOTARY_KEY_ID:-}" && -n "${APPLE_NOTARY_ISSUER:-}" ]]; then
  HAS_KEY_NOTARY=1
elif [[ -n "${APPLE_ID:-}" && -n "${APPLE_APP_PASSWORD:-}" && -n "${APPLE_TEAM_ID:-}" ]]; then
  HAS_APPLE_ID_NOTARY=1
fi

if [[ "$HAS_KEY_NOTARY" == "1" ]]; then
  echo "==> Notarizing DMG using App Store Connect API key"
  xcrun notarytool submit "$DMG_PATH" \
    --key "$APPLE_NOTARY_KEY_PATH" \
    --key-id "$APPLE_NOTARY_KEY_ID" \
    --issuer "$APPLE_NOTARY_ISSUER" \
    --wait
  xcrun stapler staple "$DMG_PATH"
  xcrun stapler validate "$DMG_PATH"
  spctl --assess --type open --context context:primary-signature --verbose=2 "$DMG_PATH"
elif [[ "$HAS_APPLE_ID_NOTARY" == "1" ]]; then
  echo "==> Notarizing DMG using Apple ID credentials"
  xcrun notarytool submit "$DMG_PATH" \
    --apple-id "$APPLE_ID" \
    --password "$APPLE_APP_PASSWORD" \
    --team-id "$APPLE_TEAM_ID" \
    --wait
  xcrun stapler staple "$DMG_PATH"
  xcrun stapler validate "$DMG_PATH"
  spctl --assess --type open --context context:primary-signature --verbose=2 "$DMG_PATH"
elif [[ "$REQUIRE_NOTARIZATION" == "1" ]]; then
  echo "error: REQUIRE_NOTARIZATION=1 but no complete notarization credentials were provided" >&2
  exit 1
else
  echo "warning: Notarization credentials not set; skipping notarization & stapling"
fi

# 8. Strict verification block
echo "==> Verifying binary architectures"
for bin in a2all a2all-engine a2all-gui a2all-cli; do
  bin_path="$APP_DIR/Contents/MacOS/${bin}"
  test -x "$bin_path"
  lipo -info "$bin_path"
  file "$bin_path"
done

echo "==> Verifying mounted DMG contents"
VERIFY_MOUNT="$(mktemp -d "${TMPDIR:-/tmp}/a2all-verify.XXXXXX")"
hdiutil attach -nobrowse -readonly -mountpoint "$VERIFY_MOUNT" "$DMG_PATH" >/dev/null
for required in \
  "$VERIFY_MOUNT/a2all.app/Contents/MacOS/a2all" \
  "$VERIFY_MOUNT/a2all.app/Contents/MacOS/a2all-engine" \
  "$VERIFY_MOUNT/a2all.app/Contents/MacOS/a2all-gui" \
  "$VERIFY_MOUNT/a2all.app/Contents/MacOS/a2all-cli" \
  "$VERIFY_MOUNT/a2all.app/Contents/Resources/AppIcon.icns"; do
  if [[ ! -f "$required" ]]; then
    echo "error: missing required file in DMG: ${required}" >&2
    exit 1
  fi
done
if [[ ! -L "$VERIFY_MOUNT/Applications" ]]; then
  echo "error: missing Applications symlink in DMG" >&2
  exit 1
fi
hdiutil detach "$VERIFY_MOUNT" -quiet
rmdir "$VERIFY_MOUNT" || true
VERIFY_MOUNT=""

# 9. Generate SHA-256 checksum sidecar
if command -v shasum >/dev/null 2>&1; then
  SHA256="$(shasum -a 256 "$DMG_PATH" | awk '{print $1}')"
else
  SHA256="$(sha256sum "$DMG_PATH" | awk '{print $1}')"
fi
printf '%s  %s\n' "$SHA256" "$(basename "$DMG_PATH")" > "${DMG_PATH}.sha256"

echo "==> Built and verified ${DMG_PATH}"
echo "==> SHA-256: ${SHA256} (saved to ${DMG_PATH}.sha256)"
