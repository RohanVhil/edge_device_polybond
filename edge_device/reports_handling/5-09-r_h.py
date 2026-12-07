import os
import json
import sys
import time
from datetime import datetime
import pytz
import enum
import re
import zlib
import math

sys.path.insert(0, "../")
from control import control_base as ctrl
import path_config
from database.local_db import LocalDatabaseManager
from google.protobuf.wrappers_pb2 import FloatValue, DoubleValue

class SubcomponentType(enum.IntEnum):
    STRING = 1
    MPPT = 2
    CELL = 3
    RACK = 4

UNASSIGNED_JSON_PATH = os.path.join(path_config.path_cfg.base_path, "reports_handling", "unassigned_devices.json")
UNASSIGNED_BIN_PATH = os.path.join(path_config.path_cfg.base_path, "reports_handling", "unassigned_data.bin")
UNSENT_TELEMETRY_BIN_PATH = os.path.join(path_config.path_cfg.base_path, "reports_handling", "unsent_telemetry.bin")

def set_localdate():
    epoch_timestamp = int(time.time())
    utc_date = datetime.fromtimestamp(epoch_timestamp, tz=pytz.utc)
    local_timezone = pytz.timezone('Asia/Kolkata')
    return utc_date.astimezone(local_timezone).strftime('%Y-%m-%d')

def _get_temp_negative_id(raw_device_id: str) -> int:
    crc_hash = zlib.crc32(str(raw_device_id).encode('utf-8')) & 0x7FFFFFFF
    return -crc_hash if crc_hash != 0 else -1

class dataBank:
    report_period: int = 120
    publisher = None
    last_known_statuses: dict = {}
    is_first_status_run: bool = True

    _cached_id_map: dict = {}
    _id_map_mtime: float = 0

    def __init__(self) -> None:
        self.db_mgr = LocalDatabaseManager()
        self.db_mgr.init_db()

    def _load_id_map(self):
        map_path = os.path.join(path_config.path_cfg.base_path, "reports_handling", "device_id_map.json")
        if os.path.exists(map_path):
            try:
                current_mtime = os.path.getmtime(map_path)
                if current_mtime != self._id_map_mtime:
                    with open(map_path, 'r') as map_file:
                        self._cached_id_map = json.load(map_file)
                        self._id_map_mtime = current_mtime
            except Exception as e:
                print(f"[ID MAPPING ERROR] Failed loading device_id_map.json: {e}")
        return self._cached_id_map

    def _get_numeric_device_id(self, raw_device_id, id_map):
        raw_id_str = str(raw_device_id).strip()

        # 1. Exact string match against device_id_map.json (highest priority)
        if raw_id_str in id_map:
            return int(id_map[raw_id_str])

        # 2. Directly numeric string ("60", "61", "70")
        if raw_id_str.isdigit():
            return int(raw_id_str)

        # 3. Match unique serial / part from colon-separated string ("solar-inverter:SG320HX-20:I2631600951")
        parts = raw_id_str.split(":")
        if len(parts) >= 3:
            composite = f"{parts[1]}:{parts[2]}"
            if composite in id_map:
                return int(id_map[composite])
            if parts[2] in id_map:
                return int(id_map[parts[2]])

        return None

    def _set_float(self, field, val):
        """Safely assigns numeric values to DoubleValue or FloatValue wrapper fields."""
        if val is None:
            return
        try:
            f_type = type(field)
            if f_type == DoubleValue:
                field.CopyFrom(DoubleValue(value=float(val)))
            elif f_type == FloatValue:
                field.CopyFrom(FloatValue(value=float(val)))
            else:
                field.value = float(val)
        except Exception:
            try:
                field.value = float(val)
            except Exception:
                pass

    def _cache_unassigned_telemetry(self, unassigned_data_dict, timestamp):
        if not unassigned_data_dict:
            return

        metadata = {}
        if os.path.exists(UNASSIGNED_JSON_PATH):
            try:
                with open(UNASSIGNED_JSON_PATH, "r") as f:
                    metadata = json.load(f)
            except Exception:
                metadata = {}

        for raw_id, val in unassigned_data_dict.items():
            metadata[str(raw_id)] = {
                "device_type": str(val.get("type", "")),
                "temp_negative_id": _get_temp_negative_id(str(raw_id)),
                "last_seen_epoch": int(timestamp),
                "status": "AWAITING_ID_ASSIGNMENT"
            }

        try:
            with open(UNASSIGNED_JSON_PATH, "w") as f:
                json.dump(metadata, f, indent=2)
        except Exception as e:
            print(f"[UNASSIGNED CACHE ERROR] Failed updating metadata JSON: {e}")

        temp_batch = self._build_telemetry_batch_from_aggregated(unassigned_data_dict, timestamp, allow_unassigned=True)
        binary_payload = temp_batch.SerializeToString()

        try:
            with open(UNASSIGNED_BIN_PATH, "ab") as f:
                f.write(len(binary_payload).to_bytes(4, byteorder='big'))
                f.write(binary_payload)
            print(f"[UNASSIGNED CACHE] Saved binary payload for unassigned device(s) ({len(unassigned_data_dict)}).")
        except Exception as e:
            print(f"[UNASSIGNED CACHE ERROR] Failed writing binary queue: {e}")

    def _try_flush_unassigned_queue(self):
        if not os.path.exists(UNASSIGNED_BIN_PATH) or not os.path.exists(UNASSIGNED_JSON_PATH):
            return

        id_map = self._load_id_map()
        if not id_map:
            return

        try:
            with open(UNASSIGNED_JSON_PATH, "r") as f:
                pending_metadata = json.load(f)
        except Exception:
            return

        unresolved = [raw_id for raw_id in pending_metadata.keys() if self._get_numeric_device_id(raw_id, id_map) is None]
        if unresolved:
            return

        import reports_handling.enercog_telemetry_pb2 as enercog_telemetry_pb2

        temp_to_real_id = {
            _get_temp_negative_id(raw_id): self._get_numeric_device_id(raw_id, id_map)
            for raw_id in pending_metadata.keys()
            if self._get_numeric_device_id(raw_id, id_map) is not None
        }

        reprocessed_batches = []
        try:
            with open(UNASSIGNED_BIN_PATH, "rb") as f:
                while True:
                    length_bytes = f.read(4)
                    if not length_bytes:
                        break
                    length = int.from_bytes(length_bytes, byteorder='big')
                    binary_payload = f.read(length)

                    batch = enercog_telemetry_pb2.TelemetryBatch()
                    batch.ParseFromString(binary_payload)

                    for comp in batch.component_readings:
                        if comp.device_id in temp_to_real_id:
                            comp.device_id = temp_to_real_id[comp.device_id]

                    for weather in batch.weather_readings:
                        if weather.device_id in temp_to_real_id:
                            weather.device_id = temp_to_real_id[weather.device_id]

                    for sub in batch.subcomponent_readings:
                        if sub.device_id in temp_to_real_id:
                            sub.device_id = temp_to_real_id[sub.device_id]

                    reprocessed_batches.append(batch)

            if self.publisher is not None:
                for b in reprocessed_batches:
                    self.publisher.queue.append(b)

            os.remove(UNASSIGNED_BIN_PATH)
            os.remove(UNASSIGNED_JSON_PATH)
            print("[RE-INDEX SUCCESS] Flushed pending unassigned binary queue after device ID assignment.")

        except Exception as e:
            print(f"[RE-INDEX ERROR] Failed re-indexing binary queue: {e}")

    def _save_unsent_batch_binary(self, telemetry_batch):
        try:
            binary_payload = telemetry_batch.SerializeToString()
            with open(UNSENT_TELEMETRY_BIN_PATH, "ab") as f:
                f.write(len(binary_payload).to_bytes(4, byteorder='big'))
                f.write(binary_payload)
            print(f"[OFFLINE STORAGE] Saved unsent TelemetryBatch ({len(binary_payload)} bytes) to local binary disk file.")
        except Exception as e:
            print(f"[OFFLINE STORAGE ERROR] Failed persisting unsent telemetry batch: {e}")

    def _retry_unsent_telemetry_file(self):
        if not os.path.exists(UNSENT_TELEMETRY_BIN_PATH):
            return

        if self.publisher is None or not getattr(self.publisher, "is_connected", True):
            return

        import reports_handling.enercog_telemetry_pb2 as enercog_telemetry_pb2

        try:
            batches = []
            with open(UNSENT_TELEMETRY_BIN_PATH, "rb") as f:
                while True:
                    length_bytes = f.read(4)
                    if not length_bytes:
                        break
                    length = int.from_bytes(length_bytes, byteorder='big')
                    binary_payload = f.read(length)

                    batch = enercog_telemetry_pb2.TelemetryBatch()
                    batch.ParseFromString(binary_payload)
                    batches.append(batch)

            if batches:
                for b in batches:
                    self.publisher.queue.append(b)
                os.remove(UNSENT_TELEMETRY_BIN_PATH)
                print(f"[OFFLINE RECOVERY] Successfully re-queued {len(batches)} offline TelemetryBatch(es) from SD storage.")

        except Exception as e:
            print(f"[OFFLINE RECOVERY ERROR] Failed processing offline unsent file: {e}")

    def _check_and_dispatch_status_on_change(self, data_source, timestamp):
        """Dispatches status ON STARTUP and ONLY ON CHANGE (1 = Online, 2 = Offline)."""
        try:
            import reports_handling.enercog_status_pb2 as enercog_status_pb2

            id_map = self._load_id_map()
            epoch_ms = int(timestamp * 1000) if timestamp < 10000000000 else int(timestamp)
            current_statuses = {}

            for raw_device_id, val in data_source.items():
                if not isinstance(val, dict): continue
                raw_id_str = str(raw_device_id)
                voltage = val.get("L1_voltage") or val.get("voltage") or val.get("total_power") or val.get("ambient_temperature")
                current_statuses[raw_id_str] = 2 if voltage is not None and float(voltage) > 0 else 1

            changed_statuses = {}
            for dev_id_str, status_val in current_statuses.items():
                if self.is_first_status_run or self.last_known_statuses.get(dev_id_str) != status_val:
                    changed_statuses[dev_id_str] = status_val

            if changed_statuses:
                status_batch = enercog_status_pb2.DeviceStatusBatch()
                sorted_devs = sorted(changed_statuses.items(), key=lambda x: self._get_numeric_device_id(x[0], id_map) or 0)

                for raw_device_id, status_val in sorted_devs:
                    numeric_device_id = self._get_numeric_device_id(raw_device_id, id_map)
                    if numeric_device_id is None: continue

                    dev_status = status_batch.device_statuses.add()
                    dev_status.device_id = numeric_device_id
                    dev_status.device_status = status_val
                    dev_status.last_updated_at = epoch_ms

                if self.publisher is not None and len(status_batch.device_statuses) > 0:
                    self.publisher.queue.append(status_batch)
                    self.last_known_statuses.update(current_statuses)
                    log_reason = "Initial Startup" if self.is_first_status_run else f"State Change ({len(changed_statuses)} dev)"
                    print(f"[STATUS DISPATCH] Dispatched DeviceStatusBatch ({log_reason}).")

                self.is_first_status_run = False

        except Exception as e:
            print(f"[STATUS DISPATCH ERROR] {e}")

    def _build_telemetry_batch_from_aggregated(self, agg_results: dict, timestamp: int, allow_unassigned: bool = False):
        import reports_handling.enercog_telemetry_pb2 as enercog_telemetry_pb2

        id_map = self._load_id_map()
        batch = enercog_telemetry_pb2.TelemetryBatch()
        epoch_ms = int(timestamp * 1000) if timestamp < 10000000000 else int(timestamp)

        sorted_devices = sorted(agg_results.items(), key=lambda x: self._get_numeric_device_id(x[0], id_map) or 0)

        for raw_device_id, raw_val in sorted_devices:
            if not isinstance(raw_val, dict): continue

            numeric_device_id = self._get_numeric_device_id(raw_device_id, id_map)
            if numeric_device_id is None:
                if allow_unassigned:
                    numeric_device_id = _get_temp_negative_id(str(raw_device_id))
                else:
                    continue

            # Unpack flat/nested values from SQLite aggregation
            flat_val = {}
            for k, v in raw_val.items():
                if isinstance(v, dict):
                    for sub_k, sub_v in v.items():
                        if isinstance(sub_v, dict):
                            for s_k, s_v in sub_v.items():
                                flat_val[s_k] = s_v
                        else:
                            flat_val[sub_k] = sub_v
                else:
                    flat_val[k] = v

            device_type = str(flat_val.get("type", "")).lower()

            # Parameter-level WMS detection guarantees WMS variables are routed to weather_readings
            is_wms = ("wms" in device_type or "weather" in device_type or 
                      "wms" in str(raw_device_id).lower() or 
                      "ambient_temperature" in flat_val or "global_horizontal_irradiance" in flat_val)

            if is_wms:
                weather = batch.weather_readings.add()
                weather.device_id = numeric_device_id
                weather.logged_at = epoch_ms

                self._set_float(weather.ambient_temperature_c, flat_val.get("ambient_temperature"))
                self._set_float(weather.module_temperature_c, flat_val.get("module_temperature"))
                self._set_float(weather.ghi_irradiance_wm2, flat_val.get("ghi") or flat_val.get("global_horizontal_irradiance"))
                self._set_float(weather.gti_irradiance_wm2, flat_val.get("gti") or flat_val.get("global_tilt_irradiance"))
                self._set_float(weather.wind_speed_ms, flat_val.get("wind_speed"))
                self._set_float(weather.wind_direction_deg, flat_val.get("wind_direction"))
                self._set_float(weather.humidity_percent, flat_val.get("humidity"))
            else:
                comp = batch.component_readings.add()
                comp.device_id = numeric_device_id
                comp.logged_at = epoch_ms

                p_active = flat_val.get("total_power")
                q_reactive = flat_val.get("reactive_power") or flat_val.get("Q_total")
                s_apparent = flat_val.get("apparent_power") or flat_val.get("S_total")
                pf_factor = flat_val.get("Pf") or flat_val.get("power_factor")

                # Dynamic Math Fallback if inverter exposes 3-phase V/I but not Q/S/PF
                if s_apparent is None and p_active is not None and p_active > 0:
                    l1_v, l2_v, l3_v = flat_val.get("L1_voltage"), flat_val.get("L2_voltage"), flat_val.get("L3_voltage")
                    l1_i, l2_i, l3_i = flat_val.get("L1_current"), flat_val.get("L2_current"), flat_val.get("L3_current")
                    if l1_v and l2_v and l3_v and l1_i and l2_i and l3_i:
                        v_avg = (l1_v + l2_v + l3_v) / 3.0
                        i_avg = (l1_i + l2_i + l3_i) / 3.0
                        s_apparent = 1.73205 * v_avg * i_avg

                if pf_factor is None and p_active is not None and s_apparent is not None and s_apparent > 0:
                    pf_factor = min(1.0, max(0.0, float(p_active) / float(s_apparent)))

                if q_reactive is None and s_apparent is not None and p_active is not None and s_apparent >= p_active:
                    q_reactive = math.sqrt(max(0.0, s_apparent**2 - p_active**2))

                self._set_float(comp.active_power_w, p_active)
                self._set_float(comp.reactive_power_var, q_reactive)
                self._set_float(comp.apparent_power_va, s_apparent)
                self._set_float(comp.frequency_hz, flat_val.get("acfreq"))
                self._set_float(comp.power_factor, pf_factor)

                self._set_float(comp.l1_voltage, flat_val.get("L1_voltage"))
                self._set_float(comp.l2_voltage, flat_val.get("L2_voltage"))
                self._set_float(comp.l3_voltage, flat_val.get("L3_voltage"))

                self._set_float(comp.l1_current, flat_val.get("L1_current"))
                self._set_float(comp.l2_current, flat_val.get("L2_current"))
                self._set_float(comp.l3_current, flat_val.get("L3_current"))

                self._set_float(comp.l1_power_w, flat_val.get("L1_power"))
                self._set_float(comp.l2_power_w, flat_val.get("L2_power"))
                self._set_float(comp.l3_power_w, flat_val.get("L3_power"))

                self._set_float(comp.input_power_w, flat_val.get("input_power"))
                self._set_float(comp.cabinet_temperature_c, flat_val.get("temperature"))

                self._set_float(comp.total_energy_kwh, flat_val.get("total_energy"))
                self._set_float(comp.import_energy_kwh, flat_val.get("import_energy"))
                self._set_float(comp.export_energy_kwh, flat_val.get("export_energy"))

                # --- SUBCOMPONENT EXTRACTION (MPPT & STRINGS) ---
                sub_dict = {}

                def _parse_param(param_k, param_v):
                    if param_v is None or not isinstance(param_v, (int, float)): return

                    m_mppt = re.match(r"^mppt([0-9]+)_(voltage|current|power)$", str(param_k), re.IGNORECASE)
                    if m_mppt:
                        sub_id = int(m_mppt.group(1))
                        metric = m_mppt.group(2).lower()
                        key = (SubcomponentType.MPPT, sub_id)
                        if key not in sub_dict: sub_dict[key] = {}
                        sub_dict[key][metric] = float(param_v)
                        return

                    m_str = re.match(r"^string([0-9]+)_(current|voltage|power)$", str(param_k), re.IGNORECASE)
                    if m_str:
                        sub_id = int(m_str.group(1))
                        metric = m_str.group(2).lower()
                        key = (SubcomponentType.STRING, sub_id)
                        if key not in sub_dict: sub_dict[key] = {}
                        sub_dict[key][metric] = float(param_v)

                for k, v in flat_val.items():
                    _parse_param(k, v)

                sorted_subs = sorted(sub_dict.items(), key=lambda x: (x[0][0], x[0][1]))

                for (sub_type, sub_id), metrics in sorted_subs:
                    sub = batch.subcomponent_readings.add()
                    sub.device_id = numeric_device_id
                    sub.subcomponent_id = sub_id
                    sub.subcomponent_type = int(sub_type)
                    sub.logged_at = epoch_ms

                    if "voltage" in metrics: self._set_float(sub.voltage, metrics["voltage"])
                    if "current" in metrics: self._set_float(sub.current, metrics["current"])
                    if "power" in metrics: self._set_float(sub.power_w, metrics["power"])

        return batch

    def _build_payload_batch(self, data_source, timestamp):
        """Constructs 1-second live SCADA payload & checks for device status changes."""
        self._check_and_dispatch_status_on_change(data_source, timestamp)

        id_map = self._load_id_map()
        unassigned_data = {
            k: v for k, v in data_source.items()
            if isinstance(v, dict) and self._get_numeric_device_id(k, id_map) is None
        }

        if unassigned_data:
            self._cache_unassigned_telemetry(unassigned_data, timestamp)

        self._try_flush_unassigned_queue()

        return self._build_telemetry_batch_from_aggregated(data_source, timestamp)

    def runDataLoop(self):
        while not os.path.exists(path_config.path_cfg.base_path + "devices.json"):
            time.sleep(1)

        last_report_time = time.time()

        while os.path.exists(path_config.path_cfg.base_path + "devices.json"):
            try:
                try:
                    with open(path_config.path_cfg.base_path + "reports_handling/report_cfg.json") as report_cfg:
                        report_config = json.load(report_cfg)
                    self.report_period = report_config.get("reporting_period", 120)
                except Exception:
                    self.report_period = 120

                current_time = time.time()
                if current_time - last_report_time >= self.report_period:
                    end_ts_sec = int(current_time)
                    start_ts_sec = end_ts_sec - self.report_period

                    end_ts_ms = end_ts_sec * 1000
                    start_ts_ms = start_ts_sec * 1000

                    # 1. Flush offline unsent binary queue
                    self._retry_unsent_telemetry_file()

                    # 2. Extract aggregated metrics matching millisecond epoch range
                    agg_results = self.db_mgr.get_5min_aggregated_metrics(start_ts_ms, end_ts_ms)

                    if agg_results:
                        batch = self._build_telemetry_batch_from_aggregated(agg_results, end_ts_ms)

                        if len(batch.component_readings) > 0 or len(batch.weather_readings) > 0:
                            is_online = getattr(self.publisher, "is_connected", True) if self.publisher else False

                            if self.publisher is not None and is_online:
                                self.publisher.queue.append(batch)
                                print(f"[CLOUD TELEMETRY] Dispatched {self.report_period}s aggregated batch ({len(batch.component_readings)} comp, {len(batch.weather_readings)} weather).")
                            else:
                                self._save_unsent_batch_binary(batch)

                    last_report_time = current_time
            except Exception as e:
                print(f"[REPORTS ERROR] Failed running telemetry dispatch loop: {e}")

            time.sleep(1)

data_handler : dataBank = None
