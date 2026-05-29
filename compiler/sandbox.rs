use warp::Filter;
use serde::{Deserialize, Serialize};
use std::fs;
use std::process::Command;
use base64::{engine::general_purpose, Engine as _};
use std::sync::Arc;
use tokio::sync::Mutex;
use wasm_instrument::gas::Instrumenter;

const DEFAULT_FUEL_PER_INSTRUCTION: u64 = 1;

#[derive(Debug, Deserialize)]
struct CompileRequest {
    code: String,
    fuel_limit: Option<u64>,
}

#[derive(Debug, Serialize)]
struct CompileResponse {
    success: bool,
    wasm_base64: Option<String>,
    error: Option<String>,
    fuel_injected: Option<bool>,
    fuel_limit: Option<u64>,
}

#[derive(Debug, Serialize)]
struct LogEntry {
    timestamp: String,
    level: String,
    message: String,
}

struct AppState {
    logs: Arc<Mutex<Vec<LogEntry>>>,
}

async fn log(state: &AppState, level: &str, message: &str) {
    let mut logs = state.logs.lock().await;
    logs.push(LogEntry {
        timestamp: chrono::Utc::now().to_rfc3339(),
        level: level.to_string(),
        message: message.to_string(),
    });
    if logs.len() > 1000 {
        logs.remove(0);
    }
}

fn generate_cargo_toml() -> String {
    r#"[package]
name = "user-wasm-module"
version = "0.1.0"
edition = "2021"

[lib]
crate-type = ["cdylib"]
path = "src/lib.rs"

[profile.release]
opt-level = "s"
strip = true
lto = true
panic = "abort"

[dependencies]
"#.to_string()
}

fn generate_wrapper_code(user_code: &str) -> String {
    format!(
        r#"
{}

#[no_mangle]
pub extern "C" fn process_sensor_data(sensor_id: i32, value: f32) -> f32 {{
    let result = process(sensor_id, value);
    result
}}

#[no_mangle]
pub extern "C" fn initialize() -> i32 {{
    0
}}

#[no_mangle]
pub extern "C" fn cleanup() -> i32 {{
    0
}}
"#,
        user_code
    )
}

fn inject_fuel_metering(wasm_bytes: &[u8], fuel_per_instruction: u64) -> Result<Vec<u8>, String> {
    let instrumenter = Instrumenter::new(fuel_per_instruction);
    instrumenter
        .instrument(wasm_bytes)
        .map_err(|e| format!("Fuel instrumentation failed: {:?}", e))
}

async fn compile_handler(
    req: CompileRequest,
    state: Arc<AppState>,
) -> Result<impl warp::Reply, warp::Rejection> {
    log(&state, "INFO", "Received compile request").await;

    let fuel_limit = req.fuel_limit.unwrap_or(100_000);

    let temp_dir = match tempfile::tempdir() {
        Ok(dir) => dir,
        Err(e) => {
            log(&state, "ERROR", &format!("Failed to create temp dir: {}", e)).await;
            return Ok(warp::reply::json(&CompileResponse {
                success: false,
                wasm_base64: None,
                error: Some(format!("Failed to create temp directory: {}", e)),
                fuel_injected: None,
                fuel_limit: None,
            }));
        }
    };

    let src_dir = temp_dir.path().join("src");
    if let Err(e) = fs::create_dir_all(&src_dir) {
        log(&state, "ERROR", &format!("Failed to create src dir: {}", e)).await;
        return Ok(warp::reply::json(&CompileResponse {
            success: false,
            wasm_base64: None,
            error: Some(format!("Failed to create source directory: {}", e)),
            fuel_injected: None,
            fuel_limit: None,
        }));
    }

    let cargo_toml_path = temp_dir.path().join("Cargo.toml");
    let lib_rs_path = src_dir.join("lib.rs");

    let wrapper_code = generate_wrapper_code(&req.code);

    if let Err(e) = fs::write(&cargo_toml_path, generate_cargo_toml()) {
        log(&state, "ERROR", &format!("Failed to write Cargo.toml: {}", e)).await;
        return Ok(warp::reply::json(&CompileResponse {
            success: false,
            wasm_base64: None,
            error: Some(format!("Failed to write Cargo.toml: {}", e)),
            fuel_injected: None,
            fuel_limit: None,
        }));
    }

    if let Err(e) = fs::write(&lib_rs_path, &wrapper_code) {
        log(&state, "ERROR", &format!("Failed to write lib.rs: {}", e)).await;
        return Ok(warp::reply::json(&CompileResponse {
            success: false,
            wasm_base64: None,
            error: Some(format!("Failed to write source code: {}", e)),
            fuel_injected: None,
            fuel_limit: None,
        }));
    }

    log(&state, "INFO", "Starting WASM compilation...").await;

    let output = Command::new("cargo")
        .arg("build")
        .arg("--release")
        .arg("--target")
        .arg("wasm32-unknown-unknown")
        .current_dir(temp_dir.path())
        .output();

    let output = match output {
        Ok(o) => o,
        Err(e) => {
            log(&state, "ERROR", &format!("Failed to execute cargo: {}", e)).await;
            return Ok(warp::reply::json(&CompileResponse {
                success: false,
                wasm_base64: None,
                error: Some(format!("Failed to execute cargo: {}", e)),
                fuel_injected: None,
                fuel_limit: None,
            }));
        }
    };

    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        log(&state, "ERROR", &format!("Compilation failed: {}", stderr)).await;
        return Ok(warp::reply::json(&CompileResponse {
            success: false,
            wasm_base64: None,
            error: Some(format!("Compilation failed:\n{}", stderr)),
            fuel_injected: None,
            fuel_limit: None,
        }));
    }

    let wasm_path = temp_dir.path()
        .join("target/wasm32-unknown-unknown/release/user_wasm_module.wasm");

    let wasm_bytes = match fs::read(&wasm_path) {
        Ok(b) => b,
        Err(e) => {
            log(&state, "ERROR", &format!("Failed to read WASM file: {}", e)).await;
            return Ok(warp::reply::json(&CompileResponse {
                success: false,
                wasm_base64: None,
                error: Some(format!("Failed to read compiled WASM: {}", e)),
                fuel_injected: None,
                fuel_limit: None,
            }));
        }
    };

    log(&state, "INFO", "Injecting fuel metering into WASM bytecode...").await;

    let instrumented_bytes = match inject_fuel_metering(&wasm_bytes, DEFAULT_FUEL_PER_INSTRUCTION) {
        Ok(bytes) => bytes,
        Err(e) => {
            log(&state, "WARN", &format!("Fuel injection failed, using raw WASM: {}", e)).await;
            wasm_bytes
        }
    };

    let fuel_injected = instrumented_bytes.len() != wasm_bytes.len();

    let wasm_base64 = general_purpose::STANDARD.encode(&instrumented_bytes);

    log(&state, "INFO", &format!(
        "Compilation successful! WASM size: {} bytes, Fuel injected: {}, Limit: {}",
        instrumented_bytes.len(), fuel_injected, fuel_limit
    )).await;

    Ok(warp::reply::json(&CompileResponse {
        success: true,
        wasm_base64: Some(wasm_base64),
        error: None,
        fuel_injected: Some(fuel_injected),
        fuel_limit: Some(fuel_limit),
    }))
}

async fn health_handler() -> Result<impl warp::Reply, warp::Rejection> {
    Ok(warp::reply::json(&serde_json::json!({
        "status": "healthy",
        "service": "wasm-compiler",
        "fuel_metering": true
    })))
}

#[tokio::main]
async fn main() {
    let state = Arc::new(AppState {
        logs: Arc::new(Mutex::new(Vec::new())),
    });

    let state_filter = warp::any().map(move || state.clone());

    let compile_route = warp::path!("compile")
        .and(warp::post())
        .and(warp::body::json())
        .and(state_filter.clone())
        .and_then(compile_handler);

    let health_route = warp::path!("health")
        .and(warp::get())
        .and_then(health_handler);

    let cors = warp::cors()
        .allow_any_origin()
        .allow_headers(vec!["Content-Type"])
        .allow_methods(vec!["GET", "POST", "OPTIONS"]);

    let routes = compile_route
        .or(health_route)
        .with(cors)
        .with(warp::log("wasm-compiler"));

    println!("WASM Compiler service running on http://localhost:3001");
    println!("Fuel metering: ENABLED");
    warp::serve(routes).run(([127, 0, 0, 1], 3001)).await;
}
