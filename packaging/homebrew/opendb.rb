class Opendb < Formula
  desc "Single-file embedded HTAP SQL database with transactional row storage and columnar analytics"
  homepage "https://github.com/opendb-dev/opendb"
  version "0.1.0-alpha.1"
  license "MIT"

  on_macos do
    on_arm do
      url "https://github.com/opendb-dev/opendb/releases/download/v#{version}/OpenDB-#{version}-macos-arm64.zip"
      sha256 :no_check
    end
    on_intel do
      url "https://github.com/opendb-dev/opendb/releases/download/v#{version}/OpenDB-#{version}-macos-x86_64.zip"
      sha256 :no_check
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/opendb-dev/opendb/releases/download/v#{version}/OpenDB-#{version}-linux-arm64.zip"
      sha256 :no_check
    end
    on_intel do
      url "https://github.com/opendb-dev/opendb/releases/download/v#{version}/OpenDB-#{version}-linux-x86_64.zip"
      sha256 :no_check
    end
  end

  def install
    bin.install "bin/opendb"
    include.install "include/opendb.h"
    lib.install Dir["lib/libopendb_ffi.*"]
    if File.exist?("lib/pkgconfig/opendb.pc")
      (lib/"pkgconfig").install "lib/pkgconfig/opendb.pc"
    end
    doc.install "README.md", "CHANGELOG.md", "LICENSE", "THIRD_PARTY_NOTICES.md"
  end

  test do
    out = shell_output("#{bin}/opendb :memory: -c \"CREATE TABLE t(id BIGINT); INSERT INTO t VALUES (42); SELECT id FROM t;\" --mode json")
    assert_match "\"rows\":[[42]]", out
  end
end
