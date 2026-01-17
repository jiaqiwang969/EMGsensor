use crate::kisler::{
    ChannelApplyRequest, ChannelSettings, ChargeSettings, EnumOption, IepeSettings, SensorType,
    SensorTypeOption, VoltageSettings,
};

const DEFAULT_VOLT_UNIT: &str = "V";

fn format_number(value: f64) -> String {
    let formatted = format!("{value:.6}");
    formatted
        .trim_end_matches('0')
        .trim_end_matches('.')
        .to_string()
}

fn parse_float_field(input: &str, field_name: &str, errors: &mut Vec<String>) -> Option<f64> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        errors.push(format!("{field_name} 不能为空"));
        return None;
    }
    match trimmed.parse::<f64>() {
        Ok(value) => Some(value),
        Err(_) => {
            errors.push(format!("{field_name} 需为数字"));
            None
        }
    }
}

#[derive(Default)]
pub struct ChannelConfigEditor {
    configs: Vec<ChannelSensorUi>,
    selected: Option<usize>,
}

impl ChannelConfigEditor {
    pub fn is_empty(&self) -> bool {
        self.configs.is_empty()
    }

    pub fn clear(&mut self) {
        self.configs.clear();
        self.selected = None;
    }

    pub fn set_configs(&mut self, configs: Vec<ChannelSensorUi>) {
        let previously_selected_channel = self.selected_channel_index();
        self.configs = configs;
        if self.configs.is_empty() {
            self.selected = None;
            return;
        }

        if let Some(channel) = previously_selected_channel {
            if let Some(idx) = self.configs.iter().position(|cfg| cfg.index == channel) {
                self.selected = Some(idx);
                return;
            }
        }

        let default_index = self.selected.unwrap_or(0).min(self.configs.len() - 1);
        self.selected = Some(default_index);
    }

    pub fn configs(&self) -> &[ChannelSensorUi] {
        &self.configs
    }

    pub fn configs_mut(&mut self) -> &mut [ChannelSensorUi] {
        &mut self.configs
    }

    pub fn selected_index(&self) -> Option<usize> {
        self.selected
    }

    pub fn selected_channel_index(&self) -> Option<u8> {
        self.selected().map(|cfg| cfg.index)
    }

    pub fn selected(&self) -> Option<&ChannelSensorUi> {
        self.selected.and_then(|idx| self.configs.get(idx))
    }

    pub fn selected_mut(&mut self) -> Option<&mut ChannelSensorUi> {
        self.selected.and_then(move |idx| self.configs.get_mut(idx))
    }

    pub fn selected_snapshot(&self) -> Option<ChannelSensorUi> {
        self.selected().cloned()
    }

    pub fn selected_label(&self) -> Option<String> {
        self.selected().map(ChannelSensorUi::display_label)
    }

    pub fn select(&mut self, idx: usize) {
        if idx < self.configs.len() {
            self.selected = Some(idx);
        }
    }

    pub fn select_by_channel_index(&mut self, channel_index: u8) {
        if let Some(idx) = self
            .configs
            .iter()
            .position(|cfg| cfg.index == channel_index)
        {
            self.selected = Some(idx);
        }
    }

    pub fn clear_status_for_selected(&mut self) {
        if let Some(cfg) = self.selected_mut() {
            cfg.status_message = None;
        }
    }

    pub fn set_status_message_for_channel(&mut self, channel_index: u8, message: Option<String>) {
        if let Some(cfg) = self
            .configs
            .iter_mut()
            .find(|cfg| cfg.index == channel_index)
        {
            cfg.status_message = message;
        }
    }
}

#[derive(Clone)]
pub struct ChannelSensorUi {
    pub index: u8,
    pub name_input: String,
    pub enabled: bool,
    pub sensor_type_options: Vec<SensorTypeOption>,
    pub sensor_type_choice: SensorType,
    pub voltage: ChannelVoltageForm,
    pub iepe: ChannelIepeForm,
    pub charge: ChannelChargeForm,
    pub status_message: Option<String>,
}

impl ChannelSensorUi {
    pub fn from_settings(settings: ChannelSettings) -> Self {
        let ChannelSettings {
            index,
            enabled,
            name,
            sensor_type,
            sensor_type_options,
            voltage,
            iepe,
            charge,
        } = settings;

        let mut enabled = enabled;

        let voltage_form = ChannelVoltageForm {
            sensor_unit: voltage.sensor_unit,
            sensitivity: format_number(voltage.sensitivity),
            physical_unit: if voltage.physical_unit.trim().is_empty() {
                DEFAULT_VOLT_UNIT.to_string()
            } else {
                voltage.physical_unit
            },
            physical_range: format_number(voltage.physical_range),
            custom_unit: voltage.custom_unit,
            base_sensitivity: voltage.sensitivity,
            base_physical_range: voltage.physical_range,
        };

        let mut iepe_form = ChannelIepeForm {
            sensor_unit: iepe.sensor_unit,
            sensitivity: format_number(iepe.sensitivity),
            physical_unit: iepe.physical_unit,
            physical_range: format_number(iepe.physical_range),
            custom_unit: iepe.custom_unit,
            const_current_options: iepe.const_current_options,
            const_current_key: iepe.const_current,
            base_sensitivity: iepe.sensitivity,
            base_physical_range: iepe.physical_range,
        };

        let sensor_type_choice = sensor_type;

        let charge_form = ChannelChargeForm {
            sensor_unit: if charge.sensor_unit.trim().is_empty() {
                "pC/N".to_string()
            } else {
                charge.sensor_unit
            },
            sensitivity: format_number(charge.sensitivity),
            physical_unit: if charge.physical_unit.trim().is_empty() {
                "N".to_string()
            } else {
                charge.physical_unit
            },
            physical_range: format_number(charge.physical_range),
            custom_unit: charge.custom_unit,
            base_sensitivity: charge.sensitivity,
            base_physical_range: charge.physical_range,
        };

        let iepe_default_range = format_number(5.0);
        if index <= 4 {
            if !enabled {
                enabled = true;
            }
            if sensor_type == SensorType::Iepe {
                if iepe_form.sensitivity.trim().is_empty()
                    || iepe_form
                        .sensitivity
                        .trim()
                        .parse::<f64>()
                        .map(|value| value.abs() < f64::EPSILON)
                        .unwrap_or(true)
                {
                    iepe_form.sensitivity = format_number(100.0);
                    iepe_form.base_sensitivity = 100.0;
                }
                if iepe_form.sensor_unit.trim().is_empty() {
                    iepe_form.sensor_unit = "mV/g".to_string();
                }
                if iepe_form.physical_unit.trim().is_empty() {
                    iepe_form.physical_unit = "g".to_string();
                }
                if iepe_form.physical_range.trim().is_empty()
                    || iepe_form
                        .physical_range
                        .trim()
                        .parse::<f64>()
                        .map(|value| value < 1.0)
                        .unwrap_or(true)
                {
                    iepe_form.physical_range = iepe_default_range.clone();
                    iepe_form.base_physical_range = 5.0;
                }
                if iepe_form.const_current_key.trim().is_empty() {
                    iepe_form.const_current_key = "1".to_string();
                }
            }
        }

        Self {
            index,
            name_input: name,
            enabled,
            sensor_type_options,
            sensor_type_choice,
            voltage: voltage_form,
            iepe: iepe_form,
            charge: charge_form,
            status_message: None,
        }
    }

    pub fn display_label(&self) -> String {
        format!("通道 {} — {}", self.index, self.name_input)
    }

    pub fn display_unit(&self) -> Option<String> {
        let unit = match self.sensor_type_choice {
            SensorType::Voltage => {
                let trimmed = self.voltage.physical_unit.trim();
                if trimmed.is_empty() {
                    DEFAULT_VOLT_UNIT.to_string()
                } else {
                    trimmed.to_string()
                }
            }
            SensorType::Iepe => self.iepe.physical_unit.trim().to_string(),
            SensorType::Charge => self.charge.physical_unit.trim().to_string(),
        };
        let trimmed = unit.trim();
        if trimmed.is_empty() {
            None
        } else {
            Some(trimmed.to_string())
        }
    }

    pub fn build_apply_request(&self) -> Result<ChannelApplyRequest, Vec<String>> {
        let mut errors = Vec::new();
        let trimmed_name = self.name_input.trim();
        if trimmed_name.is_empty() {
            errors.push("通道名称不能为空".to_string());
        }

        let (voltage_sensitivity, voltage_range) = if self.sensor_type_choice == SensorType::Voltage
        {
            (
                parse_float_field(&self.voltage.sensitivity, "电压灵敏度", &mut errors)
                    .unwrap_or(self.voltage.base_sensitivity),
                parse_float_field(&self.voltage.physical_range, "电压物理量程", &mut errors)
                    .unwrap_or(self.voltage.base_physical_range),
            )
        } else {
            (
                self.voltage.base_sensitivity,
                self.voltage.base_physical_range,
            )
        };

        let (iepe_sensitivity, iepe_range) = if self.sensor_type_choice == SensorType::Iepe {
            (
                parse_float_field(&self.iepe.sensitivity, "IEPE 灵敏度", &mut errors)
                    .unwrap_or(self.iepe.base_sensitivity),
                parse_float_field(&self.iepe.physical_range, "IEPE 物理量程", &mut errors)
                    .unwrap_or(self.iepe.base_physical_range),
            )
        } else {
            (self.iepe.base_sensitivity, self.iepe.base_physical_range)
        };

        let (charge_sensitivity, charge_range) = if self.sensor_type_choice == SensorType::Charge {
            (
                parse_float_field(&self.charge.sensitivity, "Charge 灵敏度", &mut errors)
                    .unwrap_or(self.charge.base_sensitivity),
                parse_float_field(&self.charge.physical_range, "Charge 物理量程", &mut errors)
                    .unwrap_or(self.charge.base_physical_range),
            )
        } else {
            (
                self.charge.base_sensitivity,
                self.charge.base_physical_range,
            )
        };

        let const_current_key = if self.iepe.const_current_key.is_empty() {
            self.iepe
                .const_current_options
                .first()
                .map(|opt| opt.key.clone())
                .unwrap_or_else(|| "0".to_string())
        } else {
            self.iepe.const_current_key.clone()
        };

        if !errors.is_empty() {
            return Err(errors);
        }

        let voltage_settings = VoltageSettings {
            sensor_unit: self.voltage.sensor_unit.clone(),
            sensitivity: voltage_sensitivity,
            physical_unit: if self.voltage.physical_unit.trim().is_empty() {
                DEFAULT_VOLT_UNIT.to_string()
            } else {
                self.voltage.physical_unit.clone()
            },
            physical_range: voltage_range,
            custom_unit: self.voltage.custom_unit,
        };

        let iepe_settings = IepeSettings {
            sensor_unit: self.iepe.sensor_unit.clone(),
            sensitivity: iepe_sensitivity,
            physical_unit: self.iepe.physical_unit.clone(),
            physical_range: iepe_range,
            custom_unit: self.iepe.custom_unit,
            const_current: const_current_key,
            const_current_options: Vec::new(),
        };

        let charge_settings = ChargeSettings {
            sensor_unit: self.charge.sensor_unit.clone(),
            sensitivity: charge_sensitivity,
            physical_unit: self.charge.physical_unit.clone(),
            physical_range: charge_range,
            custom_unit: self.charge.custom_unit,
        };

        Ok(ChannelApplyRequest {
            index: self.index,
            enabled: self.enabled,
            name: trimmed_name.to_string(),
            sensor_type: self.sensor_type_choice,
            voltage: voltage_settings,
            iepe: iepe_settings,
            charge: charge_settings,
        })
    }
}

#[derive(Clone)]
pub struct ChannelVoltageForm {
    pub sensor_unit: String,
    pub sensitivity: String,
    pub physical_unit: String,
    pub physical_range: String,
    pub custom_unit: bool,
    pub base_sensitivity: f64,
    pub base_physical_range: f64,
}

#[derive(Clone)]
pub struct ChannelIepeForm {
    pub sensor_unit: String,
    pub sensitivity: String,
    pub physical_unit: String,
    pub physical_range: String,
    pub custom_unit: bool,
    pub const_current_options: Vec<EnumOption>,
    pub const_current_key: String,
    pub base_sensitivity: f64,
    pub base_physical_range: f64,
}

#[derive(Clone)]
pub struct ChannelChargeForm {
    pub sensor_unit: String,
    pub sensitivity: String,
    pub physical_unit: String,
    pub physical_range: String,
    pub custom_unit: bool,
    pub base_sensitivity: f64,
    pub base_physical_range: f64,
}
