use std::path::PathBuf;

// `proto/vectordb.proto` is a link to the file of the repository. The published
// crate has a copy of the file in its place.
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_dir = PathBuf::from(std::env::var("CARGO_MANIFEST_DIR")?).join("proto");
    let proto_path = proto_dir.join("vectordb.proto");

    println!("cargo:rerun-if-changed={}", proto_path.display());

    tonic_prost_build::configure().compile_protos(&[proto_path], &[proto_dir])?;
    Ok(())
}
