use eframe::egui;
use keyring::{Entry as KeyringEntry, Error as KeyringError};
use reqwest::blocking::Client;
use reqwest::redirect::Policy;
use rusb::{Direction, TransferType};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fs;
use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender, TryRecvError};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

const DEFAULT_SERVER_URL: &str = "https://bar.casualred.com/api/printers";
const DEFAULT_BEARER_TOKEN: &str = "pbk_3mJ7qR9tV2xN6cL8wY4pS1aD5fH0kZ7uQ2eT9mB4";
const KEYCHAIN_SERVICE: &str = "com.casualred.pos-printer";
const KEYCHAIN_ACCOUNT: &str = "api-bearer-token";
const MIN_POLL_INTERVAL: u64 = 1;
const MAX_POLL_INTERVAL: u64 = 300;

fn main() -> eframe::Result {
    let (usb_printers, usb_discovery_error) = match discover_usb_printers() {
        Ok(printers) => (printers, None),
        Err(error) => (Vec::new(), Some(error)),
    };
    let (mut config, config_error) = match load_settings() {
        Ok(config) => (config, None),
        Err(error) => (AppConfig::default(), Some(error)),
    };
    config.usb_printer = config
        .usb_printer
        .as_ref()
        .and_then(|saved| {
            usb_printers.iter().find(|printer| {
                printer.vendor_id == saved.vendor_id && printer.product_id == saved.product_id
            })
        })
        .cloned()
        .or_else(|| choose_default_usb_printer(&usb_printers));
    if let Some(profile) = config.printer_profiles.get_mut(config.active_printer) {
        profile.usb_printer = config.usb_printer.clone();
    }

    let (mut token, token_error) = match load_token() {
        Ok(token) => (token, None),
        Err(error) => (String::new(), Some(error)),
    };
    let shared_config = Arc::new(Mutex::new(config.clone()));
    let shared_token = Arc::new(Mutex::new(token.clone()));
    let (command_sender, command_receiver) = mpsc::channel();
    let (event_sender, event_receiver) = mpsc::channel();
    start_worker(
        Arc::clone(&shared_config),
        Arc::clone(&shared_token),
        command_receiver,
        event_sender,
    );

    let startup_status = token_error.or(config_error);
    if startup_status.is_some() {
        token.clear();
    }

    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([600.0, 620.0])
            .with_resizable(true),
        ..Default::default()
    };

    eframe::run_native(
        "Impresora POS",
        options,
        Box::new(move |_cc| {
            Ok(Box::new(PosPrinterApp {
                config,
                token,
                usb_printers,
                usb_discovery_error,
                shared_config,
                shared_token,
                command_sender,
                event_receiver,
                status: startup_status.unwrap_or_else(|| {
                    String::from("Ingresa el token y registra la impresora para iniciar.")
                }),
                notice: None,
                registering: false,
            }))
        }),
    )
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
struct AppConfig {
    server_url: String,
    printer_name: String,
    paper: String,
    poll_interval_seconds: u64,
    printer_id: String,
    usb_printer: Option<UsbPrinter>,
    printer_profiles: Vec<PrinterProfile>,
    active_printer: usize,
}

impl Default for AppConfig {
    fn default() -> Self {
        let printer_profiles = vec![PrinterProfile {
            name: String::from("Caja 1"),
            paper: String::from("80"),
            printer_id: String::new(),
            usb_printer: None,
        }];
        Self {
            server_url: DEFAULT_SERVER_URL.to_owned(),
            printer_name: String::from("Caja 1"),
            paper: String::from("80"),
            poll_interval_seconds: 5,
            printer_id: String::new(),
            usb_printer: None,
            printer_profiles,
            active_printer: 0,
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct UsbPrinter {
    vendor_id: u16,
    product_id: u16,
    label: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PrinterProfile {
    name: String,
    paper: String,
    printer_id: String,
    usb_printer: Option<UsbPrinter>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticket {
    #[serde(default)]
    ticket_number: String,
    #[serde(default = "default_currency")]
    currency: String,
    items: Vec<TicketItem>,
    total: f64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TicketItem {
    name: String,
    quantity: u32,
    unit_price: f64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
enum ApiId {
    String(String),
    Number(u64),
}

impl ApiId {
    fn as_path_segment(&self) -> Result<String, String> {
        let value = self.clone().into_string();
        validate_path_segment(&value)
            .map_err(|_| String::from("El servidor devolvió un ID con formato inválido"))?;
        Ok(value)
    }

    fn into_string(self) -> String {
        match self {
            Self::String(value) => value,
            Self::Number(value) => value.to_string(),
        }
    }
}

#[derive(Deserialize)]
struct RegistrationResponse {
    data: RegisteredPrinter,
}

#[derive(Deserialize)]
struct RegisteredPrinter {
    id: ApiId,
}

#[derive(Deserialize)]
struct NextJobResponse {
    data: Option<NextJob>,
}

#[derive(Deserialize)]
struct NextJob {
    id: ApiId,
    printer_id: ApiId,
    ticket: Option<Value>,
}

enum WorkerCommand {
    Register {
        config: AppConfig,
        token: String,
        profile_index: usize,
    },
}

enum WorkerEvent {
    Status(String),
    Registered { profile_index: usize, id: String },
    RegistrationFailed { error: String },
}

struct PosPrinterApp {
    config: AppConfig,
    token: String,
    usb_printers: Vec<UsbPrinter>,
    usb_discovery_error: Option<String>,
    shared_config: Arc<Mutex<AppConfig>>,
    shared_token: Arc<Mutex<String>>,
    command_sender: Sender<WorkerCommand>,
    event_receiver: Receiver<WorkerEvent>,
    status: String,
    notice: Option<(String, Instant)>,
    registering: bool,
}

impl eframe::App for PosPrinterApp {
    fn update(&mut self, ctx: &egui::Context, _frame: &mut eframe::Frame) {
        self.receive_worker_events();

        egui::CentralPanel::default().show(ctx, |ui| {
            egui::ScrollArea::vertical().show(ui, |ui| {
                ui.heading("Impresora POS");
                ui.label("Registro y recepción de trabajos desde el servidor.");
                ui.add_space(10.0);

                ui.label("Servidor web:");
                ui.text_edit_singleline(&mut self.config.server_url);

                self.ensure_printer_profiles();
                ui.horizontal(|ui| {
                    ui.label("Impresora:");
                    let selected = self
                        .config
                        .printer_profiles
                        .get(self.config.active_printer)
                        .map(|profile| profile.name.as_str())
                        .unwrap_or("Nueva impresora");
                    egui::ComboBox::from_id_salt("printer_profile")
                        .selected_text(selected)
                        .show_ui(ui, |ui| {
                            let profiles: Vec<(usize, String)> = self
                                .config
                                .printer_profiles
                                .iter()
                                .enumerate()
                                .map(|(index, profile)| (index, profile.name.clone()))
                                .collect();
                            for (index, name) in profiles {
                                if ui
                                    .selectable_label(
                                        self.config.active_printer == index,
                                        &name,
                                    )
                                    .clicked()
                                {
                                    self.select_printer_profile(index);
                                }
                            }
                        });
                    if ui.button("Nueva impresora").clicked() {
                        self.add_printer_profile();
                    }
                });

                ui.label("Nombre de impresora:");
                ui.text_edit_singleline(&mut self.config.printer_name);

                ui.horizontal(|ui| {
                    ui.label("Papel al registrar:");
                    egui::ComboBox::from_id_salt("paper")
                        .selected_text(format!("{} mm", self.config.paper))
                        .show_ui(ui, |ui| {
                            ui.selectable_value(
                                &mut self.config.paper,
                                String::from("58"),
                                "58 mm",
                            );
                            ui.selectable_value(
                                &mut self.config.paper,
                                String::from("80"),
                                "80 mm",
                            );
                        });
                });

                ui.horizontal(|ui| {
                    ui.label("Consultar cada:");
                    ui.add(
                        egui::DragValue::new(&mut self.config.poll_interval_seconds)
                            .range(MIN_POLL_INTERVAL..=MAX_POLL_INTERVAL)
                            .suffix(" s"),
                    );
                });

                ui.label("Dispositivo local:");
                if self.usb_printers.is_empty() {
                    ui.colored_label(
                        egui::Color32::RED,
                        self.usb_discovery_error
                            .as_deref()
                            .unwrap_or("No se detectó una impresora USB compatible."),
                    );
                } else {
                    let selected = self
                        .config
                        .usb_printer
                        .as_ref()
                        .map(|printer| printer.label.as_str())
                        .unwrap_or("Selecciona una impresora");
                    egui::ComboBox::from_id_salt("usb_printer")
                        .selected_text(selected)
                        .show_ui(ui, |ui| {
                            for printer in &self.usb_printers {
                                ui.selectable_value(
                                    &mut self.config.usb_printer,
                                    Some(printer.clone()),
                                    &printer.label,
                                );
                            }
                            ui.small(
                                "USB directo usa ESC/POS; baud_rate no aplica a esta conexión USB.",
                            );
                        });
                }

                ui.label("PRINTER_ID:");
                if self.config.printer_id.is_empty() {
                    ui.label("Sin registrar");
                } else {
                    ui.monospace(&self.config.printer_id);
                }

                ui.add_space(8.0);
                ui.label("Token Bearer (se guarda en el llavero de macOS):");
                ui.add(
                    egui::TextEdit::singleline(&mut self.token)
                        .password(true)
                        .desired_width(420.0),
                );

                ui.horizontal(|ui| {
                    if ui.button("Guardar configuración").clicked() {
                        self.save_configuration();
                    }
                    if ui.button("Guardar token seguro").clicked() {
                        self.save_token();
                    }
                    let can_register = self.config.printer_id.is_empty() && !self.registering;
                    if ui
                        .add_enabled(
                            can_register,
                            egui::Button::new("Registrar impresora (1 vez)"),
                        )
                        .clicked()
                    {
                        self.register_printer();
                    }
                    if !self.config.printer_id.is_empty() {
                        if ui.button("Reconfigurar impresora").clicked() {
                            self.reset_registration();
                        }
                    }
                });

                if ui.button("Imprimir ticket de prueba local").clicked() {
                    let result = match self.config.usb_printer.as_ref() {
                        Some(printer) => {
                            let columns = if self.config.paper == "58" { 32 } else { 48 };
                            send_usb_ticket(printer, &render_ticket(&test_ticket(), columns))
                        }
                        None => Err(String::from("Selecciona la impresora USB local.")),
                    };
                    self.set_notice(match result {
                        Ok(()) => String::from("Ticket de prueba enviado por USB."),
                        Err(error) => error,
                    });
                }

                ui.add_space(10.0);
                ui.label(format!("Estado: {}", self.status));
                if let Some((notice, created_at)) = &self.notice {
                    ui.add_space(4.0);
                    ui.label(notice);
                    if created_at.elapsed() >= Duration::from_secs(12) {
                        self.notice = None;
                    }
                }
            });
        });
        ctx.request_repaint_after(Duration::from_millis(250));
    }
}

impl PosPrinterApp {
    fn ensure_printer_profiles(&mut self) {
        if self.config.printer_profiles.is_empty() {
            self.config.printer_profiles = vec![PrinterProfile {
                name: self.config.printer_name.clone(),
                paper: self.config.paper.clone(),
                printer_id: self.config.printer_id.clone(),
                usb_printer: self.config.usb_printer.clone(),
            }];
            self.config.active_printer = 0;
        }
    }

    fn sync_active_printer_profile(&mut self) {
        self.ensure_printer_profiles();
        let index = self.config.active_printer;
        if let Some(profile) = self.config.printer_profiles.get_mut(index) {
            profile.name = self.config.printer_name.clone();
            profile.paper = self.config.paper.clone();
            profile.printer_id = self.config.printer_id.clone();
            profile.usb_printer = self.config.usb_printer.clone();
        }
    }

    fn select_printer_profile(&mut self, index: usize) {
        self.sync_active_printer_profile();
        self.config.active_printer = index;
        if let Some(profile) = self.config.printer_profiles.get(index).cloned() {
            self.config.printer_name = profile.name;
            self.config.paper = profile.paper;
            self.config.printer_id = profile.printer_id;
            self.config.usb_printer = profile.usb_printer;
        }
        self.update_shared_config();
    }

    fn add_printer_profile(&mut self) {
        self.sync_active_printer_profile();
        let number = self.config.printer_profiles.len() + 1;
        self.config.printer_profiles.push(PrinterProfile {
            name: format!("Caja {number}"),
            paper: String::from("80"),
            printer_id: String::new(),
            usb_printer: None,
        });
        self.config.active_printer = self.config.printer_profiles.len() - 1;
        let profile = self.config.printer_profiles[self.config.active_printer].clone();
        self.config.printer_name = profile.name;
        self.config.paper = profile.paper;
        self.config.printer_id = profile.printer_id;
        self.config.usb_printer = profile.usb_printer;
        self.update_shared_config();
    }

    fn reset_registration(&mut self) {
        let previous_printer_id = self.config.printer_id.clone();
        self.config.printer_id.clear();
        self.sync_active_printer_profile();
        match save_settings(&self.config) {
            Ok(()) => {
                self.update_shared_config();
                self.status = format!(
                    "Registro quitado (antes: {}). Puedes volver a configurar y registrar.",
                    previous_printer_id
                );
            }
            Err(error) => {
                self.config.printer_id = previous_printer_id;
                self.set_notice(format!(
                    "No se pudo borrar el registro guardado: {error}"
                ));
            }
        }
    }

    fn receive_worker_events(&mut self) {
        loop {
            match self.event_receiver.try_recv() {
                Ok(WorkerEvent::Status(status)) => self.status = status,
                Ok(WorkerEvent::Registered { profile_index, id }) => {
                    self.registering = false;
                    if profile_index == self.config.active_printer {
                        self.config.printer_id = id.clone();
                    }
                    if let Some(profile) = self.config.printer_profiles.get_mut(profile_index) {
                        profile.printer_id = id;
                    }
                    self.sync_active_printer_profile();
                    match save_settings(&self.config) {
                        Ok(()) => {
                            self.update_shared_config();
                            self.status = format!(
                                "Impresora registrada. PRINTER_ID: {}",
                                self.config.printer_id
                            );
                        }
                        Err(error) => {
                            self.status = format!(
                                "Registro completado, pero no se pudo guardar PRINTER_ID: {error}"
                            );
                        }
                    }
                }
                Ok(WorkerEvent::RegistrationFailed { error }) => {
                    self.registering = false;
                    self.status = format!("No se pudo registrar: {error}");
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    self.status = String::from("Se detuvo el servicio de polling.");
                    break;
                }
            }
        }
    }

    fn save_configuration(&mut self) {
        if let Err(error) = validate_config(&self.config) {
            self.set_notice(error);
            return;
        }
        self.sync_active_printer_profile();
        match save_settings(&self.config) {
            Ok(()) => {
                self.update_shared_config();
                self.set_notice(String::from("Configuración guardada."));
            }
            Err(error) => self.set_notice(error),
        }
    }

    fn save_token(&mut self) {
        if self.token.trim().is_empty() {
            self.set_notice(String::from("Ingresa el token Bearer antes de guardarlo."));
            return;
        }
        match store_token(&self.token) {
            Ok(()) => {
                let failed = match self.shared_token.lock() {
                    Ok(mut token) => {
                        *token = self.token.clone();
                        false
                    }
                    Err(_) => true,
                };
                if failed {
                    self.set_notice(String::from("No se pudo actualizar el token en memoria."));
                } else {
                    self.set_notice(String::from(
                        "Token guardado de forma segura en el llavero.",
                    ));
                }
            }
            Err(error) => self.set_notice(error),
        }
    }

    fn register_printer(&mut self) {
        if let Err(error) = validate_config(&self.config) {
            self.set_notice(error);
            return;
        }
        self.sync_active_printer_profile();
        if self.token.trim().is_empty() {
            self.set_notice(String::from("Ingresa el token Bearer antes de registrar."));
            return;
        }
        if self.config.usb_printer.is_none() {
            self.set_notice(String::from("Selecciona la impresora USB local."));
            return;
        }
        if let Err(error) = store_token(&self.token) {
            self.set_notice(error);
            return;
        }
        if let Err(error) = save_settings(&self.config) {
            self.set_notice(error);
            return;
        }
        let token_update_failed = match self.shared_token.lock() {
            Ok(mut token) => {
                *token = self.token.clone();
                false
            }
            Err(_) => true,
        };
        if token_update_failed {
            self.set_notice(String::from(
                "No se pudo preparar el token para el registro.",
            ));
            return;
        }
        self.update_shared_config();
        let command = WorkerCommand::Register {
            config: self.config.clone(),
            token: self.token.clone(),
            profile_index: self.config.active_printer,
        };
        match self.command_sender.send(command) {
            Ok(()) => {
                self.registering = true;
                self.status = String::from("Registrando impresora en el servidor...");
            }
            Err(_) => self.set_notice(String::from("El servicio de polling no está disponible.")),
        }
    }

    fn update_shared_config(&mut self) {
        self.sync_active_printer_profile();
        let failed = match self.shared_config.lock() {
            Ok(mut config) => {
                *config = self.config.clone();
                false
            }
            Err(_) => true,
        };
        if failed {
            self.set_notice(String::from("No se pudo actualizar la configuración."));
        }
    }

    fn set_notice(&mut self, message: String) {
        self.notice = Some((message, Instant::now()));
    }
}

fn start_worker(
    shared_config: Arc<Mutex<AppConfig>>,
    shared_token: Arc<Mutex<String>>,
    command_receiver: Receiver<WorkerCommand>,
    event_sender: Sender<WorkerEvent>,
) {
    thread::spawn(move || {
        let client = match Client::builder()
            .timeout(Duration::from_secs(20))
            .redirect(Policy::none())
            .build()
        {
            Ok(client) => client,
            Err(error) => {
                let _ = event_sender.send(WorkerEvent::Status(format!(
                    "No se pudo iniciar el cliente HTTPS: {error}"
                )));
                return;
            }
        };

        loop {
            loop {
                match command_receiver.try_recv() {
                    Ok(command) => {
                        handle_worker_command(command, &client, &event_sender);
                    }
                    Err(TryRecvError::Empty) => break,
                    Err(TryRecvError::Disconnected) => return,
                }
            }

            let config = match shared_config.lock() {
                Ok(config) => config.clone(),
                Err(_) => {
                    let _ = event_sender.send(WorkerEvent::Status(String::from(
                        "No se pudo leer la configuración del servicio.",
                    )));
                    thread::sleep(Duration::from_secs(1));
                    continue;
                }
            };
            let token = match shared_token.lock() {
                Ok(token) => token.clone(),
                Err(_) => {
                    let _ = event_sender.send(WorkerEvent::Status(String::from(
                        "No se pudo leer el token del servicio.",
                    )));
                    thread::sleep(Duration::from_secs(1));
                    continue;
                }
            };

            if token.is_empty() {
                let _ = event_sender.send(WorkerEvent::Status(String::from(
                    "Esperando token seguro y registro de impresora.",
                )));
            } else {
                let mut printer_configs = Vec::new();
                if config.printer_profiles.is_empty() {
                    printer_configs.push(config.clone());
                } else {
                    for profile in &config.printer_profiles {
                        let mut printer_config = config.clone();
                        printer_config.printer_name = profile.name.clone();
                        printer_config.paper = profile.paper.clone();
                        printer_config.printer_id = profile.printer_id.clone();
                        printer_config.usb_printer = profile.usb_printer.clone();
                        printer_configs.push(printer_config);
                    }
                }

                let registered: Vec<&AppConfig> = printer_configs
                    .iter()
                    .filter(|printer| !printer.printer_id.is_empty())
                    .collect();
                if registered.is_empty() {
                    let _ = event_sender.send(WorkerEvent::Status(String::from(
                        "Esperando registro de al menos una impresora.",
                    )));
                } else {
                    let mut last_status = String::new();
                    for printer in registered {
                        match poll_next_job(&client, printer, &token) {
                            Ok(Some(job)) => {
                                last_status =
                                    process_job(&client, printer, &token, job);
                            }
                            Ok(None) => {
                                last_status = format!(
                                    "Conectada; {} impresora(s) esperando trabajos.",
                                    printer_configs
                                        .iter()
                                        .filter(|item| !item.printer_id.is_empty())
                                        .count()
                                );
                            }
                            Err(error) => {
                                last_status =
                                    format!("Error consultando trabajos: {error}");
                            }
                        }
                    }
                    let _ = event_sender.send(WorkerEvent::Status(last_status));
                }
            }

            let seconds = config
                .poll_interval_seconds
                .clamp(MIN_POLL_INTERVAL, MAX_POLL_INTERVAL);
            match command_receiver.recv_timeout(Duration::from_secs(seconds)) {
                Ok(command) => handle_worker_command(command, &client, &event_sender),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => return,
            }
        }
    });
}

fn handle_worker_command(
    command: WorkerCommand,
    client: &Client,
    event_sender: &Sender<WorkerEvent>,
) {
    match command {
        WorkerCommand::Register {
            config,
            token,
            profile_index,
        } => {
            let result = register_printer(client, &config, &token);
            match result {
                Ok(id) => {
                    let _ = event_sender.send(WorkerEvent::Registered {
                        profile_index,
                        id,
                    });
                }
                Err(error) => {
                    let _ = event_sender.send(WorkerEvent::RegistrationFailed {
                        error,
                    });
                }
            }
        }
    }
}

fn register_printer(client: &Client, config: &AppConfig, token: &str) -> Result<String, String> {
    let base_url = validated_server_url(&config.server_url)?;
    let response = client
        .post(format!("{base_url}/api/printers"))
        .bearer_auth(token)
        .json(&serde_json::json!({
            "nombre": config.printer_name,
            "papel": config.paper
        }))
        .send()
        .map_err(|error| format!("No se pudo conectar al servidor: {error}"))?;
    let response = require_success(response, "Registro")?;
    let registered: RegistrationResponse = response
        .json()
        .map_err(|error| format!("Respuesta de registro inválida: {error}"))?;
    let id = registered.data.id.into_string();
    validate_path_segment(&id)?;
    Ok(id)
}

fn poll_next_job(
    client: &Client,
    config: &AppConfig,
    token: &str,
) -> Result<Option<NextJob>, String> {
    let base_url = validated_server_url(&config.server_url)?;
    let printer_id = validate_path_segment(&config.printer_id)?;
    let response = client
        .get(format!("{base_url}/api/printers/{printer_id}/jobs/next"))
        .bearer_auth(token)
        .send()
        .map_err(|error| format!("No se pudo consultar /jobs/next: {error}"))?;
    let response = require_success(response, "Consulta de trabajos")?;
    let envelope: NextJobResponse = response
        .json()
        .map_err(|error| format!("Respuesta de trabajos inválida: {error}"))?;
    Ok(envelope.data)
}

fn process_job(client: &Client, config: &AppConfig, token: &str, job: NextJob) -> String {
    let job_id = match job.id.as_path_segment() {
        Ok(id) => id.to_owned(),
        Err(error) => return format!("Trabajo no procesado: {error}"),
    };
    let expected_printer_id = match validate_path_segment(&config.printer_id) {
        Ok(id) => id.to_owned(),
        Err(error) => return format!("PRINTER_ID inválido: {error}"),
    };
    if job.printer_id.as_path_segment().ok().as_deref() != Some(expected_printer_id.as_str()) {
        let error = String::from("El trabajo pertenece a otra impresora.");
        return match fail_job(client, config, token, &job_id, &error) {
            Ok(()) => format!("Trabajo {job_id} rechazado y reencolado: {error}"),
            Err(fail_error) => {
                format!(
                    "Trabajo {job_id}: {error}; tampoco se pudo informar el fallo: {fail_error}"
                )
            }
        };
    }

    let result = match job.ticket {
        Some(payload) => serde_json::from_value::<Ticket>(payload)
            .map_err(|error| format!("Ticket inválido: {error}"))
            .and_then(|ticket| {
                validate_ticket(&ticket)?;
                let printer = config
                    .usb_printer
                    .as_ref()
                    .ok_or_else(|| String::from("No hay una impresora USB seleccionada"))?;
                let columns = if config.paper == "58" { 32 } else { 48 };
                let data = render_ticket(&ticket, columns);
                send_usb_ticket(printer, &data)
            }),
        None => Err(String::from("La respuesta del servidor no incluye ticket")),
    };

    match result {
        Ok(()) => match ack_job(client, config, token, &job_id) {
            Ok(()) => format!("Trabajo {job_id} impreso y confirmado al servidor."),
            Err(error) => format!(
                "Trabajo {job_id} enviado, pero falló el ACK: {error}. El servidor podría reentregarlo."
            ),
        },
        Err(error) => match fail_job(client, config, token, &job_id, &error) {
            Ok(()) => format!("Falló el trabajo {job_id}; se informó al servidor: {error}"),
            Err(fail_error) => format!(
                "Falló el trabajo {job_id}: {error}; no se pudo informar el fallo: {fail_error}"
            ),
        },
    }
}

fn ack_job(client: &Client, config: &AppConfig, token: &str, job_id: &str) -> Result<(), String> {
    let base_url = validated_server_url(&config.server_url)?;
    let job_id = validate_path_segment(job_id)?;
    let response = client
        .post(format!("{base_url}/api/print-jobs/{job_id}/ack"))
        .bearer_auth(token)
        .send()
        .map_err(|error| format!("No se pudo enviar ACK: {error}"))?;
    require_success(response, "ACK")?;
    Ok(())
}

fn fail_job(
    client: &Client,
    config: &AppConfig,
    token: &str,
    job_id: &str,
    error_message: &str,
) -> Result<(), String> {
    let base_url = validated_server_url(&config.server_url)?;
    let job_id = validate_path_segment(job_id)?;
    let response = client
        .post(format!("{base_url}/api/print-jobs/{job_id}/fail"))
        .bearer_auth(token)
        .json(&serde_json::json!({ "error": error_message }))
        .send()
        .map_err(|error| format!("No se pudo informar el fallo: {error}"))?;
    require_success(response, "Reporte de fallo")?;
    Ok(())
}

fn require_success(
    response: reqwest::blocking::Response,
    operation: &str,
) -> Result<reqwest::blocking::Response, String> {
    let status = response.status();
    if status.is_success() {
        Ok(response)
    } else {
        Err(format!("{operation}: el servidor respondió HTTP {status}"))
    }
}

fn validated_server_url(value: &str) -> Result<String, String> {
    let mut value = value.trim().trim_end_matches('/').to_owned();
    let parsed = reqwest::Url::parse(&value)
        .map_err(|error| format!("URL del servidor inválida: {error}"))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(String::from("No incluyas credenciales dentro de la URL"));
    }
    let secure = parsed.scheme() == "https";
    let local_http = parsed.scheme() == "http"
        && parsed.host_str().is_some_and(|host| {
            host == "localhost"
                || host
                    .parse::<IpAddr>()
                    .is_ok_and(|address| address.is_loopback())
        });
    if !secure && !local_http {
        return Err(String::from(
            "El servidor debe usar HTTPS (HTTP solo se permite en localhost)",
        ));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(String::from(
            "La URL no debe incluir query ni fragmento",
        ));
    }
    if parsed.path() == "/api/printers" {
        value = format!(
            "{}://{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or_default()
        );
        if let Some(port) = parsed.port() {
            value.push_str(&format!(":{port}"));
        }
    } else if parsed.path() != "/" {
        return Err(String::from(
            "Configura el origen del servidor o la URL completa /api/printers",
        ));
    }
    Ok(value.trim_end_matches('/').to_owned())
}

fn validate_path_segment(value: &str) -> Result<&str, String> {
    if value.is_empty()
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
    {
        return Err(String::from(
            "El ID debe contener solo letras, números, - o _",
        ));
    }
    Ok(value)
}

fn validate_config(config: &AppConfig) -> Result<(), String> {
    validated_server_url(&config.server_url)?;
    if config.printer_name.trim().is_empty() {
        return Err(String::from("El nombre de impresora no puede quedar vacío"));
    }
    if config.paper != "58" && config.paper != "80" {
        return Err(String::from("El papel debe ser 58 o 80"));
    }
    if !(MIN_POLL_INTERVAL..=MAX_POLL_INTERVAL).contains(&config.poll_interval_seconds) {
        return Err(format!(
            "El intervalo debe estar entre {MIN_POLL_INTERVAL} y {MAX_POLL_INTERVAL} segundos"
        ));
    }
    Ok(())
}

fn settings_path() -> Result<PathBuf, String> {
    let home = std::env::var_os("HOME")
        .ok_or_else(|| String::from("No se pudo determinar la carpeta del usuario"))?;
    Ok(PathBuf::from(home)
        .join("Library")
        .join("Application Support")
        .join("Impresora POS")
        .join("settings.json"))
}

fn load_settings() -> Result<AppConfig, String> {
    let path = settings_path()?;
    match fs::read(&path) {
        Ok(bytes) => {
            let mut config: AppConfig = serde_json::from_slice(&bytes)
                .map_err(|error| format!("No se pudo leer la configuración: {error}"))?;
            if config.server_url.trim().trim_end_matches('/')
                == "https://bar.casualred.com"
            {
                config.server_url = DEFAULT_SERVER_URL.to_owned();
            }
            if config.printer_profiles.is_empty() {
                config.printer_profiles = vec![PrinterProfile {
                    name: config.printer_name.clone(),
                    paper: config.paper.clone(),
                    printer_id: config.printer_id.clone(),
                    usb_printer: config.usb_printer.clone(),
                }];
                config.active_printer = 0;
            } else if let Some(profile) =
                config.printer_profiles.get(config.active_printer).cloned()
            {
                config.printer_name = profile.name;
                config.paper = profile.paper;
                config.printer_id = profile.printer_id;
                config.usb_printer = profile.usb_printer;
            }
            Ok(config)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(AppConfig::default()),
        Err(error) => Err(format!("No se pudo abrir la configuración: {error}")),
    }
}

fn save_settings(config: &AppConfig) -> Result<(), String> {
    let path = settings_path()?;
    let parent = path
        .parent()
        .ok_or_else(|| String::from("Ruta de configuración inválida"))?;
    fs::create_dir_all(parent)
        .map_err(|error| format!("No se pudo crear la carpeta de configuración: {error}"))?;
    let bytes = serde_json::to_vec_pretty(config)
        .map_err(|error| format!("No se pudo serializar la configuración: {error}"))?;
    fs::write(path, bytes).map_err(|error| format!("No se pudo guardar la configuración: {error}"))
}

fn load_token() -> Result<String, String> {
    let entry = KeyringEntry::new(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
        .map_err(|error| format!("No se pudo abrir el llavero de macOS: {error}"))?;
    match entry.get_password() {
        Ok(token) if !token.trim().is_empty() => Ok(token),
        Err(KeyringError::NoEntry) => Ok(DEFAULT_BEARER_TOKEN.to_owned()),
        Err(error) => Err(format!("No se pudo leer el token del llavero: {error}")),
        Ok(_) => Ok(DEFAULT_BEARER_TOKEN.to_owned()),
    }
}

fn store_token(token: &str) -> Result<(), String> {
    let entry = KeyringEntry::new(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT)
        .map_err(|error| format!("No se pudo abrir el llavero de macOS: {error}"))?;
    entry
        .set_password(token)
        .map_err(|error| format!("No se pudo guardar el token en el llavero: {error}"))
}

fn discover_usb_printers() -> Result<Vec<UsbPrinter>, String> {
    let devices = rusb::devices().map_err(|error| format!("No se pudo enumerar USB: {error}"))?;
    let mut printers = Vec::new();

    for device in devices.iter() {
        let descriptor = device
            .device_descriptor()
            .map_err(|error| format!("No se pudo leer el descriptor USB: {error}"))?;
        let config = device
            .config_descriptor(0)
            .map_err(|error| format!("No se pudo leer la configuración USB: {error}"))?;
        let supports_bulk_printing = config.interfaces().any(|interface| {
            interface.descriptors().any(|setting| {
                setting.class_code() == 7
                    && setting.endpoint_descriptors().any(|endpoint| {
                        endpoint.direction() == Direction::Out
                            && endpoint.transfer_type() == TransferType::Bulk
                    })
            })
        });
        if !supports_bulk_printing {
            continue;
        }

        let label = match device.open() {
            Ok(handle) => match handle.read_product_string_ascii(&descriptor) {
                Ok(product) => format!(
                    "{} ({:04x}:{:04x})",
                    product,
                    descriptor.vendor_id(),
                    descriptor.product_id()
                ),
                Err(error) => {
                    return Err(format!(
                        "No se pudo leer el nombre de la impresora USB: {error}"
                    ))
                }
            },
            Err(error) => return Err(format!("No se pudo abrir la impresora USB: {error}")),
        };
        printers.push(UsbPrinter {
            vendor_id: descriptor.vendor_id(),
            product_id: descriptor.product_id(),
            label,
        });
    }

    printers.sort_by_key(|printer| {
        let label = printer.label.to_ascii_lowercase();
        !(label.contains("pos58") || label.contains("pos80"))
    });
    Ok(printers)
}

fn choose_default_usb_printer(printers: &[UsbPrinter]) -> Option<UsbPrinter> {
    printers.first().cloned()
}

fn default_currency() -> String {
    String::from("ARS")
}

fn test_ticket() -> Ticket {
    Ticket {
        ticket_number: String::from("PRUEBA"),
        currency: String::from("ARS"),
        items: vec![TicketItem {
            name: String::from("Impresora POS"),
            quantity: 1,
            unit_price: 100.0,
        }],
        total: 100.0,
    }
}

fn validate_ticket(ticket: &Ticket) -> Result<(), String> {
    if ticket.items.is_empty() {
        return Err(String::from("El ticket debe tener al menos un producto"));
    }
    if !ticket.total.is_finite() || ticket.total < 0.0 {
        return Err(String::from("El total debe ser un importe válido"));
    }
    if ticket.currency.is_empty() || ticket.currency.len() > 5 {
        return Err(String::from("La moneda debe tener entre 1 y 5 caracteres"));
    }
    for item in &ticket.items {
        if item.name.trim().is_empty() || item.quantity == 0 {
            return Err(String::from(
                "Cada producto necesita nombre y cantidad mayor que cero",
            ));
        }
        if !item.unit_price.is_finite() || item.unit_price < 0.0 {
            return Err(String::from("El precio de cada producto debe ser válido"));
        }
    }
    Ok(())
}

fn send_usb_ticket(printer: &UsbPrinter, data: &[u8]) -> Result<(), String> {
    let devices = rusb::devices().map_err(|error| format!("No se pudo enumerar USB: {error}"))?;
    let mut target = None;

    'devices: for device in devices.iter() {
        let descriptor = device
            .device_descriptor()
            .map_err(|error| format!("No se pudo leer el descriptor USB: {error}"))?;
        if descriptor.vendor_id() != printer.vendor_id
            || descriptor.product_id() != printer.product_id
        {
            continue;
        }

        let config = device
            .config_descriptor(0)
            .map_err(|error| format!("No se pudo leer la configuración USB: {error}"))?;
        for interface in config.interfaces() {
            for setting in interface.descriptors() {
                if setting.class_code() != 7 {
                    continue;
                }
                if let Some(endpoint) = setting.endpoint_descriptors().find(|endpoint| {
                    endpoint.direction() == Direction::Out
                        && endpoint.transfer_type() == TransferType::Bulk
                }) {
                    target = Some((device, setting.interface_number(), endpoint.address()));
                    break 'devices;
                }
            }
        }
    }

    let (device, interface, endpoint) =
        target.ok_or_else(|| String::from("La impresora USB ya no está conectada"))?;
    let handle = device
        .open()
        .map_err(|error| format!("No se pudo abrir la impresora USB: {error}"))?;
    handle
        .claim_interface(interface)
        .map_err(|error| format!("No se pudo acceder a la interfaz USB: {error}"))?;

    let sent = handle.write_bulk(endpoint, data, Duration::from_secs(8));
    let released = handle.release_interface(interface);
    match (sent, released) {
        (Ok(bytes), Ok(())) if bytes == data.len() => Ok(()),
        (Ok(bytes), Ok(())) => Err(format!(
            "La impresora recibió {bytes} de {} bytes",
            data.len()
        )),
        (Err(error), Ok(())) => Err(format!("Falló el envío USB: {error}")),
        (Ok(bytes), Err(error)) => Err(format!(
            "Se enviaron {bytes} bytes, pero no se pudo liberar la interfaz USB: {error}"
        )),
        (Err(send_error), Err(release_error)) => Err(format!(
            "Falló el envío USB: {send_error}; tampoco se pudo liberar la interfaz: {release_error}"
        )),
    }
}

fn render_ticket(ticket: &Ticket, columns: usize) -> Vec<u8> {
    let columns = if columns >= 48 { 48 } else { 32 };
    let mut output = vec![0x1b, b'@'];
    output.extend_from_slice(&[0x1b, b'a', 1, 0x1b, b'E', 1]);
    append_wrapped(&mut output, "TICKET DE VENTA", columns);
    output.extend_from_slice(&[0x1b, b'E', 0]);
    if !ticket.ticket_number.is_empty() {
        append_wrapped(
            &mut output,
            &format!("Nro: {}", ticket.ticket_number),
            columns,
        );
    }
    output.push(b'\n');
    output.extend_from_slice(&[0x1b, b'a', 0]);

    for item in &ticket.items {
        append_wrapped(&mut output, &item.name, columns);
        let subtotal = item.quantity as f64 * item.unit_price;
        append_wrapped(
            &mut output,
            &format!(
                "{} x {} {:.2} = {:.2}",
                item.quantity, ticket.currency, item.unit_price, subtotal
            ),
            columns,
        );
    }

    output.push(b'\n');
    output.extend_from_slice(&[0x1b, b'E', 1]);
    append_wrapped(
        &mut output,
        &format!("TOTAL: {} {:.2}", ticket.currency, ticket.total),
        columns,
    );
    output.extend_from_slice(&[0x1b, b'E', 0, b'\n', b'\n', b'\n']);
    output
}

fn append_wrapped(output: &mut Vec<u8>, text: &str, columns: usize) {
    let text = ascii_text(text);
    let mut line = String::new();
    for word in text.split_whitespace() {
        if !line.is_empty() && line.len() + word.len() + 1 > columns {
            output.extend_from_slice(line.as_bytes());
            output.push(b'\n');
            line.clear();
        }
        if !line.is_empty() {
            line.push(' ');
        }
        for character in word.chars() {
            if line.len() == columns {
                output.extend_from_slice(line.as_bytes());
                output.push(b'\n');
                line.clear();
            }
            line.push(character);
        }
    }
    output.extend_from_slice(line.as_bytes());
    output.push(b'\n');
}

fn ascii_text(text: &str) -> String {
    text.chars()
        .map(|character| match character {
            'á' | 'à' | 'ä' | 'Á' | 'À' | 'Ä' => 'a',
            'é' | 'è' | 'ë' | 'É' | 'È' | 'Ë' => 'e',
            'í' | 'ì' | 'ï' | 'Í' | 'Ì' | 'Ï' => 'i',
            'ó' | 'ò' | 'ö' | 'Ó' | 'Ò' | 'Ö' => 'o',
            'ú' | 'ù' | 'ü' | 'Ú' | 'Ù' | 'Ü' => 'u',
            'ñ' | 'Ñ' => 'n',
            character if character.is_ascii() && !character.is_ascii_control() => character,
            _ => '?',
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use tiny_http::{Method, Response, Server, StatusCode};

    fn mock_server() -> (Server, String) {
        let server = Server::http("127.0.0.1:0").unwrap();
        let address = server.server_addr().to_ip().unwrap();
        (server, format!("http://{address}"))
    }

    fn assert_bearer_auth(request: &tiny_http::Request) {
        let authorization = request
            .headers()
            .iter()
            .find(|header| header.field.equiv("Authorization"))
            .unwrap();
        assert_eq!(authorization.value.as_str(), "Bearer test-token");
    }

    fn test_http_client() -> Client {
        Client::builder().redirect(Policy::none()).build().unwrap()
    }

    #[test]
    fn renders_ticket_with_esc_pos_commands_and_total() {
        let ticket = test_ticket();
        let output = render_ticket(&ticket, 32);
        let text = String::from_utf8_lossy(&output);
        assert!(output.starts_with(&[0x1b, b'@']));
        assert!(text.contains("Impresora POS"));
        assert!(text.contains("TOTAL: ARS 100.00"));
    }

    #[test]
    fn accepts_numeric_and_string_api_ids() {
        let text_id: ApiId = serde_json::from_str(r#""abc-123""#).unwrap();
        let numeric_id: ApiId = serde_json::from_str("42").unwrap();
        assert_eq!(text_id.as_path_segment().unwrap(), "abc-123");
        assert_eq!(numeric_id.into_string(), "42");
    }

    #[test]
    fn rejects_unsafe_api_path_segments() {
        assert!(validate_path_segment("../other").is_err());
        assert!(validate_path_segment("id/next").is_err());
    }

    #[test]
    fn rejects_http_for_remote_servers() {
        let error = validated_server_url("http://bar.casualred.com").unwrap_err();
        assert!(error.contains("HTTPS"));
        assert_eq!(
            validated_server_url("https://bar.casualred.com/").unwrap(),
            "https://bar.casualred.com"
        );
        assert_eq!(
            validated_server_url("https://bar.casualred.com/api/printers").unwrap(),
            "https://bar.casualred.com"
        );
    }

    #[test]
    fn rejects_invalid_ticket_values() {
        let ticket = Ticket {
            ticket_number: String::new(),
            currency: String::from("ARS"),
            items: vec![TicketItem {
                name: String::from("Producto"),
                quantity: 0,
                unit_price: 10.0,
            }],
            total: 10.0,
        };
        assert!(validate_ticket(&ticket).is_err());
    }

    #[test]
    fn registration_posts_name_and_paper_and_reads_printer_id() {
        let (server, base_url) = mock_server();
        let server_thread = thread::spawn(move || {
            let mut request = server.recv().unwrap();
            assert_eq!(request.method(), &Method::Post);
            assert_eq!(request.url(), "/api/printers");
            assert_bearer_auth(&request);
            let mut body = String::new();
            request.as_reader().read_to_string(&mut body).unwrap();
            let body: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(body["nombre"], "Caja de prueba");
            assert_eq!(body["papel"], "80");
            request
                .respond(
                    Response::from_string(r#"{"data":{"id":"printer-42"}}"#)
                        .with_status_code(StatusCode(201)),
                )
                .unwrap();
        });

        let config = AppConfig {
            server_url: base_url,
            printer_name: String::from("Caja de prueba"),
            paper: String::from("80"),
            ..AppConfig::default()
        };
        let id = register_printer(&test_http_client(), &config, "test-token").unwrap();
        assert_eq!(id, "printer-42");
        server_thread.join().unwrap();
    }

    #[test]
    fn polls_empty_queue_and_posts_ack_and_fail_to_the_job_routes() {
        let (server, base_url) = mock_server();
        let server_thread = thread::spawn(move || {
            let poll = server.recv().unwrap();
            assert_eq!(poll.method(), &Method::Get);
            assert_eq!(poll.url(), "/api/printers/printer-42/jobs/next");
            assert_bearer_auth(&poll);
            poll.respond(Response::from_string(r#"{"data":null}"#))
                .unwrap();

            let ack = server.recv().unwrap();
            assert_eq!(ack.method(), &Method::Post);
            assert_eq!(ack.url(), "/api/print-jobs/job-12/ack");
            assert_bearer_auth(&ack);
            ack.respond(Response::from_string(r#"{"ok":true}"#))
                .unwrap();

            let mut fail = server.recv().unwrap();
            assert_eq!(fail.method(), &Method::Post);
            assert_eq!(fail.url(), "/api/print-jobs/job-13/fail");
            assert_bearer_auth(&fail);
            let mut body = String::new();
            fail.as_reader().read_to_string(&mut body).unwrap();
            let body: Value = serde_json::from_str(&body).unwrap();
            assert_eq!(body["error"], "USB unavailable");
            fail.respond(Response::from_string(r#"{"ok":true}"#))
                .unwrap();
        });

        let config = AppConfig {
            server_url: base_url,
            printer_id: String::from("printer-42"),
            ..AppConfig::default()
        };
        let client = test_http_client();
        assert!(poll_next_job(&client, &config, "test-token")
            .unwrap()
            .is_none());
        ack_job(&client, &config, "test-token", "job-12").unwrap();
        fail_job(&client, &config, "test-token", "job-13", "USB unavailable").unwrap();
        server_thread.join().unwrap();
    }

    #[test]
    fn parses_pulled_job_and_ticket_payload() {
        let (server, base_url) = mock_server();
        let server_thread = thread::spawn(move || {
            let request = server.recv().unwrap();
            request
                .respond(Response::from_string(
                    r#"{"data":{"id":"job-12","printer_id":"printer-42","baud_rate":9600,"ticket":{"ticketNumber":"V-12","currency":"ARS","items":[{"name":"Cafe","quantity":2,"unitPrice":120.5}],"total":241}}}"#,
                ))
                .unwrap();
        });

        let config = AppConfig {
            server_url: base_url,
            printer_id: String::from("printer-42"),
            ..AppConfig::default()
        };
        let job = poll_next_job(&test_http_client(), &config, "test-token")
            .unwrap()
            .unwrap();
        assert_eq!(job.id.as_path_segment().unwrap(), "job-12");
        assert_eq!(job.printer_id.as_path_segment().unwrap(), "printer-42");
        let ticket: Ticket = serde_json::from_value(job.ticket.unwrap()).unwrap();
        assert_eq!(ticket.items.len(), 1);
        assert_eq!(ticket.items[0].name, "Cafe");
        assert_eq!(ticket.total, 241.0);
        server_thread.join().unwrap();
    }

    #[test]
    fn invalid_ticket_is_reported_to_fail_endpoint() {
        let (server, base_url) = mock_server();
        let server_thread = thread::spawn(move || {
            let mut request = server.recv().unwrap();
            assert_eq!(request.method(), &Method::Post);
            assert_eq!(request.url(), "/api/print-jobs/job-14/fail");
            assert_bearer_auth(&request);
            let mut body = String::new();
            request.as_reader().read_to_string(&mut body).unwrap();
            let body: Value = serde_json::from_str(&body).unwrap();
            assert!(body["error"].as_str().unwrap().contains("ticket"));
            request.respond(Response::from_string("{}")).unwrap();
        });

        let config = AppConfig {
            server_url: base_url,
            printer_id: String::from("printer-42"),
            ..AppConfig::default()
        };
        let status = process_job(
            &test_http_client(),
            &config,
            "test-token",
            NextJob {
                id: ApiId::String(String::from("job-14")),
                printer_id: ApiId::String(String::from("printer-42")),
                ticket: None,
            },
        );
        assert!(status.contains("se informó al servidor"));
        server_thread.join().unwrap();
    }
}
