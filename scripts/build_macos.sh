#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

RUST_TARGET="${RUST_TARGET:-x86_64-apple-darwin}"
SWIFT_TARGET="${SWIFT_TARGET:-x86_64-apple-macosx13.0}"
DMG_ARCH="${DMG_ARCH:-x86_64}"
APP_NAME="a2all"
APP_DIR="$ROOT_DIR/build/${APP_NAME}.app"
DIST_DIR="$ROOT_DIR/dist"
DMG_PATH="$DIST_DIR/a2all-macos-${DMG_ARCH}.dmg"

rm -rf "$ROOT_DIR/build" "$DIST_DIR"
mkdir -p "$APP_DIR/Contents/MacOS" "$APP_DIR/Contents/Resources" "$DIST_DIR"

if [[ "$RUST_TARGET" == "universal2-apple-darwin" ]]; then
  rustup target add x86_64-apple-darwin
  rustup target add aarch64-apple-darwin
  MACOSX_DEPLOYMENT_TARGET=13.0 cargo build --release --target x86_64-apple-darwin -p a2all-engine -p a2all-gui
  MACOSX_DEPLOYMENT_TARGET=13.0 cargo build --release --target aarch64-apple-darwin -p a2all-engine -p a2all-gui

  mkdir -p "$APP_DIR/Contents/MacOS"
  lipo -create \
    target/x86_64-apple-darwin/release/a2all-engine \
    target/aarch64-apple-darwin/release/a2all-engine \
    -output "$APP_DIR/Contents/MacOS/a2all-engine"
  lipo -create \
    target/x86_64-apple-darwin/release/a2all-gui \
    target/aarch64-apple-darwin/release/a2all-gui \
    -output "$APP_DIR/Contents/MacOS/a2all-gui"
else
  rustup target add "$RUST_TARGET"
  MACOSX_DEPLOYMENT_TARGET=13.0 cargo build --release --target "$RUST_TARGET" -p a2all-engine -p a2all-gui
  BIN_DIR="target/$RUST_TARGET/release"
  cp "$BIN_DIR/a2all-engine" "$APP_DIR/Contents/MacOS/a2all-engine"
  cp "$BIN_DIR/a2all-gui" "$APP_DIR/Contents/MacOS/a2all-gui"
fi

chmod +x "$APP_DIR/Contents/MacOS/a2all-engine" "$APP_DIR/Contents/MacOS/a2all-gui"

swiftc -parse-as-library -target "$SWIFT_TARGET" macos/a2all.swift -o "$APP_DIR/Contents/MacOS/a2all"
chmod +x "$APP_DIR/Contents/MacOS/a2all"

cat > "$APP_DIR/Contents/Info.plist" <<'PLIST'
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>CFBundleExecutable</key><string>a2all</string>
  <key>CFBundleIdentifier</key><string>com.a2all.app</string>
  <key>CFBundleName</key><string>a2all</string>
  <key>CFBundleDisplayName</key><string>a2all</string>
  <key>CFBundlePackageType</key><string>APPL</string>
  <key>CFBundleShortVersionString</key><string>1.0.0</string>
  <key>CFBundleVersion</key><string>1</string>
  <key>LSMinimumSystemVersion</key><string>13.0</string>
  <key>LSApplicationCategoryType</key><string>public.app-category.developer-tools</string>
  <key>NSHighResolutionCapable</key><true/>
</dict>
</plist>
PLIST

codesign --force --deep --sign - "$APP_DIR"

DMG_STAGE="$ROOT_DIR/build/dmg"
mkdir -p "$DMG_STAGE"
cp -R "$APP_DIR" "$DMG_STAGE/"
ln -s /Applications "$DMG_STAGE/Applications"

hdiutil create -volname "a2all" -srcfolder "$DMG_STAGE" -ov -format UDZO "$DMG_PATH"

echo "Built $DMG_PATH"
