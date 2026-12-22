use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc_path = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: build script runs single-threaded before invoking tonic-build.
    unsafe {
        std::env::set_var("PROTOC", protoc_path);
    }

    let proto_root = PathBuf::from("proto");
    let proto_file = proto_root.join("agent_depot/v1/depot.proto");

    println!("cargo:rerun-if-changed={}", proto_file.display());
    println!("cargo:rerun-if-changed={}", proto_root.display());

    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(&[proto_file], &[proto_root])?;

    Ok(())
}
