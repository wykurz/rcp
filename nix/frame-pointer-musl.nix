# musl with frame pointers, for static binaries whose stacks are recorded.
# scripts/frame-pointer-musl.py says why, links nothing else in its place, and checks the result.
#
# The release is the one that the pinned Rust toolchain bundles for its musl targets: rustc links
# the start files of that release beside this archive, and the script refuses another one. The
# compiler is the one that this package set builds its own musl with, the default GCC of nixpkgs.
# Its flags: -fPIC because rustc links the archive into position-independent executables, as it
# does with the bundled one, and the two frame-pointer flags because GCC omits the frame pointer
# of leaf functions unless told otherwise, and a frame missing there hides the caller of every
# such function. The wrapper of nixpkgs' compiler passes the same two flags by default; they are
# named here so that this archive does not lean on that default.
{ stdenv, fetchurl }:

stdenv.mkDerivation rec {
  pname = "musl-frame-pointers";
  version = "1.2.5";

  src = fetchurl {
    urls = [
      "https://musl.libc.org/releases/musl-${version}.tar.gz"
      "https://deb.debian.org/debian/pool/main/m/musl/musl_${version}.orig.tar.gz"
      "https://archive.ubuntu.com/ubuntu/pool/universe/m/musl/musl_${version}.orig.tar.gz"
    ];
    hash = "sha256-qaEYu+hNh2TaDqDSizqz+uhHf8fkCF2QECuFlvx8deQ=";
  };

  # the hardening flags of the compiler's wrapper are not part of this archive
  hardeningDisable = [ "all" ];
  env.CFLAGS = "-fPIC -fno-omit-frame-pointer -mno-omit-leaf-frame-pointer";
  configureFlags = [ "--disable-shared" ];
  buildFlags = [ "lib/libc.a" ];
  enableParallelBuilding = true;

  # the archive alone: rustc is given this directory with -L and must find nothing else to link
  installPhase = ''
    runHook preInstall
    install -Dm444 lib/libc.a "$out/lib/libc.a"
    runHook postInstall
  '';
  dontFixup = true;
}
