import sys
try:
    from pymodbus.client import ModbusTcpClient
    from pymodbus.client import ModbusSerialClient
    from pymodbus.exceptions import ModbusIOException
except Exception as e:
    from pymodbus.client.sync import ModbusSerialClient
    from pymodbus.client.sync import ModbusTcpClient
    from pymodbus.exceptions import ModbusIOException

from datetime import datetime, time as dtime
import enum
import random
import time
import socket
import struct
import sys
import os
from logging.handlers import TimedRotatingFileHandler

sys.path.insert(0, "../")
sys.path.insert(0,'../control/')
from control import control_base as ctrl

from pymodbus.pdu import ModbusExceptions as mexcpt
from pymodbus.pdu import ExceptionResponse as mbusresp
from pymodbus.payload import BinaryPayloadBuilder
from pymodbus.constants import Endian
from pymodbus import framer

from typing import Union
import logging

LOG_DIR = os.path.join(os.path.dirname(__file__), "modbusmasterapi_log")
os.makedirs(LOG_DIR, exist_ok=True)

logger = logging.getLogger("modbusmasterapi")
logger.setLevel(logging.DEBUG)
if not logger.handlers:
    file_handler = TimedRotatingFileHandler(
        os.path.join(LOG_DIR, "modbusmasterapi.log"),
        when="midnight",
        interval=1,
        backupCount=10,
        encoding="utf-8",
        utc=False,
    )
    formatter = logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)


class modbusTCPDetails:
    ip = None
    port = None
    address_map = None
    slave_id = 0


class modbusRTUdetails:
    port = None
    slave_id = 0
    address_map = None
    parity = 1
    stop_bits = 1
    baud = 9600


def is_client_open(client):
    if client is None:
        return False
    try:
        if callable(getattr(client, "is_socket_open", None)):
            return bool(client.is_socket_open())
    except Exception:
        pass
    return bool(getattr(client, "is_open", False))

def safe_close_client(client):
    try:
        if client is not None and callable(getattr(client, "close", None)):
            client.close()
    except Exception:
        pass

def check_modbus_response(response, context="Modbus operation"):
    if response is None:
        logging.error(f"{context} returned no response.")
        return False
    try:
        if hasattr(response, "isError") and response.isError():
            logging.error(f"{context} response error: {response}")
            return False
    except Exception as exc:
        logging.error(f"{context} response validation failed: {exc}")
        return False
    return True

class read_result(enum.IntEnum):
    success = 0
    fail_retry = 1
    fail_retry_later = 2
    fail_move = 3

    @classmethod
    def from_param(cls, obj):
        return int(obj)

class modbusRegType(enum.IntEnum):
    input = 0
    holding = 1
    discrete_input = 2
    coil = 3

    @classmethod
    def from_param(cls, obj):
        return int(obj)

class mbusErrorCodes(enum.IntEnum):
    no_error = 0
    connection_error = 1
    illegalAdrress = 2
    illegalValue = 3
    noresponse = 4

    @classmethod
    def from_param(cls, obj):
        return int(obj)

class modbusTCPDevice(ctrl.systemDevice):
    modbusTCP_comm_details: modbusTCPDetails
    mbus_client: ModbusTcpClient
    device_connected: bool
    
    def __init__(self, devicetype, commtype, ip, port, slave_id=1, address_map=None, ctrl_map=None, cfg=None) -> None:
        super().__init__(devicetype, commtype, cfg or {})
        self.modbusTCP_comm_details = modbusTCPDetails()
        self.device_connected = False
        self.modbusTCP_comm_details.ip = ip
        self.modbusTCP_comm_details.port = port
        self.port = port
        self.slave_id = slave_id
        self.addr_map = address_map or {}
        self.ctrl_map = ctrl_map or {}
        self.mbus_client = ModbusTcpClient(ip, port=port)
        logger.info("port is : %s", self.modbusTCP_comm_details.port)

    def connect(self):
        if not is_client_open(self.mbus_client):
            try:
                logger.info(f"---- Attempting TCP connection to {self.modbusTCP_comm_details.ip}:{self.modbusTCP_comm_details.port} ----")
                logging.info(f"Attempting to connect to TCP device at {self.modbusTCP_comm_details.ip}:{self.modbusTCP_comm_details.port}")
                self.device_connected = bool(self.mbus_client.connect())
                if not self.device_connected:
                    logger.warning(f"---- TCP connection failed to {self.modbusTCP_comm_details.ip} ----")
                    logging.warning(f"Connection failed to {self.modbusTCP_comm_details.ip}")
                else:
                    logger.info(f"---- TCP connection successful to {self.modbusTCP_comm_details.ip} ----")
            except Exception as e:
                logger.error(f"---- TCP connection exception: {e} ----")
                logging.error(f"TCP connection exception: {e}")
                self.device_connected = False
        else:
            self.device_connected = True
        return self.device_connected

    def close_connection(self):
        logger.info(f"---- Closing TCP connection for {self.modbusTCP_comm_details.ip} ----")
        safe_close_client(self.mbus_client)
        self.device_connected = False
        logging.info(f"Connection closed for TCP device {self.modbusTCP_comm_details.ip}")
        return False

    def hard_reset(self):
        logger.info(f"---- OS-LEVEL HARD RESET triggered for TCP device {self.modbusTCP_comm_details.ip} ----")
        try:
            if hasattr(self.mbus_client, 'socket') and self.mbus_client.socket:
                self.mbus_client.socket.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack('ii', 1, 0))
                self.mbus_client.socket.close()
        except Exception:
            pass
        safe_close_client(self.mbus_client)
        self.device_connected = False
        time.sleep(1.0)
        self.mbus_client = ModbusTcpClient(self.modbusTCP_comm_details.ip, port=self.modbusTCP_comm_details.port)

    def writeDataToRegisters(self, reg_data_list, addr):
        try:
            if not self.connect():
                logging.warning(f"Unable to write data: device {self.modbusTCP_comm_details.ip} is not connected.")
                return
            logger.info(f"Device ID: {getattr(self, 'device_id', 'N/A')}, Writing to Register: {addr}, Data: {reg_data_list}")
            response = self.mbus_client.write_registers(addr, reg_data_list, slave=self.slave_id)
            if not check_modbus_response(response, "Modbus write registers"):
                self.hard_reset()
        except ModbusIOException as e:
            logging.error(f"Modbus write error: {e}")
            self.hard_reset()
        except Exception as e:
            logging.error(f"Unable to write data due to exception: {e}")
            self.hard_reset()

    def writeCoilStatus(self, coil_data):
        try:
            if not self.connect():
                logging.warning(f"Unable to write coil status: device {self.modbusTCP_comm_details.ip} is not connected.")
                return
            address = coil_data.get("address") if isinstance(coil_data, dict) else None
            value = coil_data.get("value") if isinstance(coil_data, dict) else None
            if address is None or value is None:
                logging.error(f"Invalid coil_data: {coil_data}")
                return
            logger.info(f"Device ID: {getattr(self, 'device_id', 'N/A')}, Writing Coil to Address: {address}, Value: {value}")
            response = self.mbus_client.write_coil(address, value, slave=self.slave_id)
            if not check_modbus_response(response, "Modbus write coil"):
                self.hard_reset()
        except ModbusIOException as e:
            logging.error(f"Modbus write error: {e}")
            self.hard_reset()
        except Exception as e:
            logging.error(f"Unable to write coil status due to exception: {e}")
            self.hard_reset()

    def writeDataToCtrlRegisters(self, reg_data):
        try:
            if not self.connect():
                logging.warning(f"Unable to write control data: device {self.modbusTCP_comm_details.ip} is not connected.")
                return
            if not isinstance(reg_data, dict):
                logging.error(f"Invalid control register data: {reg_data}")
                return
            try:
                builder = BinaryPayloadBuilder(
                    byteorder=getattr(Endian, reg_data["bo"]),
                    wordorder=getattr(Endian, reg_data["wo"]),
                )
                write_method = getattr(builder, reg_data["format"])
            except KeyError as e:
                logging.error(f"Missing key in control data dictionary: {e}")
                return
            except AttributeError as e:
                logging.error(f"Invalid format or endianness in control data: {e}")
                return

            try:
                write_method(int(reg_data["value"]))
            except (KeyError, ValueError, TypeError) as e:
                logging.error(f"Invalid value for control register: {e}")
                return

            payload = builder.build()
            if len(payload) < 2:
                logging.error(f"Built payload too short: {payload}")
                return
            register_value = int.from_bytes(payload[:2], byteorder=reg_data["bo"])
            logger.info(f"Device ID: {getattr(self, 'device_id', 'N/A')}, Writing Control Register: {reg_data['address']}, Value: {reg_data['value']}, Payload: {register_value}")
            response = self.mbus_client.write_register(reg_data["address"], register_value, skip_encode=True, slave=self.slave_id)
            if not check_modbus_response(response, "Modbus write control register"):
                self.hard_reset()
        except ModbusIOException as e:
            logging.error(f"Modbus write error: {e}")
            self.hard_reset()
        except Exception as e:
            logging.error(f"Unable to write control data due to exception: {e}")
            self.hard_reset()

class modbusRTUDevice(ctrl.systemDevice):
    modbusRTU_comm_details: modbusRTUdetails
    mbus_client: ModbusSerialClient
    addr_map: dict

    def __init__(
        self, devicetype, commtype, address_map=None, control_map=None, port=None, parity=1, stop_bits=1, baud=9600, slave_id=0, rated_power=15000, cfg=None
    ) -> None:
        super().__init__(devicetype, commtype, cfg or {})
        self.modbusRTU_comm_details = modbusRTUdetails()
        self.addr_map = address_map or {}
        self.ctrl_map = control_map or {}
        self.modbusRTU_comm_details.port = port
        self.modbusRTU_comm_details.parity = parity
        self.modbusRTU_comm_details.baud = baud
        self.modbusRTU_comm_details.slave_id = slave_id
        self.slave_id = slave_id
        self.modbusRTU_comm_details.stop_bits = stop_bits

        if sys.version_info < (3, 10):
            self.mbus_client = ModbusSerialClient(method="rtu", port=self.modbusRTU_comm_details.port, baudrate=baud, timeout=3, parity=parity)
        else:
            self.mbus_client = ModbusSerialClient(self.modbusRTU_comm_details.port, framer.FramerType.RTU, baud, 8, parity, stop_bits, timeout=3)
        self.device_connected = False

    def connect(self):
        try:
            logger.info(f"---- Attempting RTU connection to {self.modbusRTU_comm_details.port} ----")
            logging.info(f"Attempting to connect to RTU device at {self.modbusRTU_comm_details.port}")
            time.sleep(0.05)
            self.device_connected = bool(self.mbus_client.connect())

            if self.device_connected:
                logger.info(f"---- RTU connection successful on {self.modbusRTU_comm_details.port}. Proceeding to flush buffers... ----")
                if hasattr(self.mbus_client, 'socket') and self.mbus_client.socket:
                    try:
                        if hasattr(self.mbus_client.socket, 'reset_input_buffer'):
                            self.mbus_client.socket.reset_input_buffer()
                            self.mbus_client.socket.reset_output_buffer()
                        else:
                            self.mbus_client.socket.flushInput()
                            self.mbus_client.socket.flushOutput()
                        logger.info("---- Serial port buffers flushed successfully ----")
                        logging.debug("Serial port buffers flushed successfully.")
                    except Exception as e:
                        logger.debug(f"---- Exception during buffer flush: {e} ----")
                        logging.debug(f"Could not flush serial buffers: {e}")
            else:
                logger.warning(f"---- RTU connection failed to {self.modbusRTU_comm_details.port} ----")
                logging.warning(f"Connection failed to {self.modbusRTU_comm_details.port}")

        except Exception as e:
            logger.error(f"---- RTU connection exception: {e} ----")
            logging.error(f"RTU connection exception: {e}")
            self.device_connected = False
        return self.device_connected

    def close_connection(self):
        if is_client_open(self.mbus_client):
            logger.info(f"---- Closing RTU connection for {self.modbusRTU_comm_details.port} ----")
            safe_close_client(self.mbus_client)
            self.device_connected = False
            logging.info(f"Connection closed for RTU device {self.modbusRTU_comm_details.port}")
        return False

    def hard_reset(self):
        logger.info(f"---- OS-LEVEL HARD RESET triggered for RTU device on {self.modbusRTU_comm_details.port} ----")
        try:
            if hasattr(self.mbus_client, 'socket') and self.mbus_client.socket:
                try:
                    if hasattr(self.mbus_client.socket, 'reset_input_buffer'):
                        self.mbus_client.socket.reset_input_buffer()
                        self.mbus_client.socket.reset_output_buffer()
                    else:
                        self.mbus_client.socket.flushInput()
                        self.mbus_client.socket.flushOutput()
                except Exception:
                    pass
            safe_close_client(self.mbus_client)
        except Exception:
            pass

        self.device_connected = False
        time.sleep(1.5)

        if sys.version_info < (3, 10):
            self.mbus_client = ModbusSerialClient(method="rtu", port=self.modbusRTU_comm_details.port, baudrate=self.modbusRTU_comm_details.baud, timeout=3, parity=self.modbusRTU_comm_details.parity)
        else:
            self.mbus_client = ModbusSerialClient(self.modbusRTU_comm_details.port, framer.FramerType.RTU, self.modbusRTU_comm_details.baud, 8, self.modbusRTU_comm_details.parity, self.modbusRTU_comm_details.stop_bits, timeout=3)
        logger.info(f"---- RTU Hard Reset Complete for {self.modbusRTU_comm_details.port} ----")

    def writeDataToRegisters(self, reg_data_list, addr):
        logger.info("----into writeDataToRegisters in modbusRTUDevice----")
        try:
            if not self.connect():
                logging.warning(f"Unable to write data: RTU device on port {self.modbusRTU_comm_details.port} is not connected.")
                return
            logger.info(f"Device ID: {getattr(self, 'device_id', 'N/A')}, Writing to Register: {addr}, Data: {reg_data_list}")
            response = self.mbus_client.write_registers(addr, reg_data_list, slave=self.slave_id)
            if not check_modbus_response(response, "Modbus write registers"):
                self.hard_reset()
        except ModbusIOException as e:
            logging.error(f"Modbus write error: {e}")
            self.hard_reset()
        except Exception as e:
            logging.error(f"Unable to write data due to exception: {e}")
            self.hard_reset()

    def writeCoilStatus(self, coil_data):
        try:
            if not self.connect():
                logging.warning(f"Unable to write coil status: RTU device on port {self.modbusRTU_comm_details.port} is not connected.")
                return
            address = coil_data.get("address") if isinstance(coil_data, dict) else None
            value = coil_data.get("value") if isinstance(coil_data, dict) else None
            if address is None or value is None:
                logging.error(f"Invalid coil_data: {coil_data}")
                return
            logger.info(f"Device ID: {getattr(self, 'device_id', 'N/A')}, Writing Coil to Address: {address}, Value: {value}")
            response = self.mbus_client.write_coil(address, value, slave=self.slave_id)
            if not check_modbus_response(response, "Modbus write coil"):
                self.hard_reset()
        except ModbusIOException as e:
            logging.error(f"Modbus write error: {e}")
            self.hard_reset()
        except Exception as e:
            logging.error(f"Unable to write coil status due to exception: {e}")
            self.hard_reset()

    def writeDataToCtrlRegisters(self, reg_data):
        logger.info("----into writeDataToCtrlRegisters----")
        try:
            if not self.connect():
                logging.warning(f"Unable to write control data: RTU device on port {self.modbusRTU_comm_details.port} is not connected.")
                return
            if not isinstance(reg_data, dict):
                logging.error(f"Invalid control register data: {reg_data}")
                return
            try:
                builder = BinaryPayloadBuilder(
                    byteorder=getattr(Endian, reg_data["bo"]),
                    wordorder=getattr(Endian, reg_data["wo"]),
                )
                write_method = getattr(builder, reg_data["format"])
            except KeyError as e:
                logging.error(f"Missing key in control data dictionary: {e}")
                return
            except AttributeError as e:
                logging.error(f"Invalid format or endianness in control data: {e}")
                return

            try:
                write_method(int(reg_data["value"]))
            except (KeyError, ValueError, TypeError) as e:
                logging.error(f"Invalid value for control register: {e}")
                return

            payload = builder.build()
            if len(payload) < 2:
                logging.error(f"Built payload too short: {payload}")
                return
            register_value = int.from_bytes(payload[:2], byteorder=reg_data["bo"])
            logger.info(f"Device ID: {getattr(self, 'device_id', 'N/A')}, Writing Control Register: {reg_data['address']}, Value: {reg_data['value']}, Payload: {register_value}")
            response = self.mbus_client.write_register(reg_data["address"], register_value, skip_encode=True, slave=self.slave_id)
            if not check_modbus_response(response, "Modbus write control register"):
                self.hard_reset()
        except ModbusIOException as e:
            logging.error(f"Modbus write error: {e}")
            self.hard_reset()
        except Exception as e:
            logging.error(f"Unable to write control data due to exception: {e}")
            self.hard_reset()

def bytes_to_registers(data, byteorder="little"):
    logger.info("----into byte_to_registers----")
    registers = []
    try:
        if data is None:
            return []
        if isinstance(data, (bytes, bytearray)):
            data = [bytes(data)]
        elif isinstance(data, list):
            if all(isinstance(x, (bytes, bytearray)) for x in data):
                data = [bytes(x) for x in data]
            else:
                data = [bytes(data)]
        else:
            data = [bytes(data)]
        for x in data:
            if isinstance(x, int):
                x = bytes([x])
            for i in range(0, len(x), 2):
                chunk = x[i:i+2]
                if len(chunk) < 2:
                    chunk = chunk + b"\x00"
                register = int.from_bytes(chunk, byteorder=byteorder)
                registers.append(register)
    except Exception as e:
        logging.error(f"Error converting bytes to registers: {e}")
        return []
    logger.info("registers after bytes_to_registers : %s", registers)
    return registers

def writeModbusData(device: Union[modbusRTUDevice, modbusTCPDevice], address, data, byteorder="little"):
    logger.info("----into writeModbusData----")
    try:
        if device is None:
            logging.error("writeModbusData called with no device.")
            return
        if not device.device_connected and not device.connect():
            logging.warning(f"Failed to connect before write for device {getattr(device, 'device_id', 'N/A')}.")
            return
        payload = bytes_to_registers(data, byteorder)
        if not payload:
            logging.warning("No payload generated for writeModbusData.")
            return
        logger.info(f"Device ID: {getattr(device, 'device_id', 'N/A')}, Writing to Register: {address}, Payload: {payload}")
        response = device.mbus_client.write_registers(address, values=payload, slave=device.slave_id)
        if not check_modbus_response(response, "writeModbusData"):
            if hasattr(device, "hard_reset"):
                device.hard_reset()
    except ModbusIOException as e:
        logging.error(f"Modbus write error: {e}")
    except Exception as e:
        logging.error(f"Unable to write data due to exception: {e}")
    finally:
        if isinstance(device, modbusRTUDevice):
            time.sleep(1.0)
            device.close_connection()
        elif isinstance(device, modbusTCPDevice):
            time.sleep(1.0)

def getData(addrmap: dict, device: Union[modbusRTUDevice, modbusTCPDevice]):
    data = []
    MAX_LENGTH = 125
    try:
        if not isinstance(addrmap, dict):
            logging.warning("Address map is not a dictionary.")
            return data
        for block, block_config in addrmap.items():
            if not isinstance(block_config, dict):
                logging.warning(f"Skipping invalid address block config for '{block}'.")
                continue
            length = block_config.get("Length")
            start_addr = block_config.get("start_address")
            reg_type = block_config.get("registers")
            if not isinstance(length, int) or length <= 0 or not isinstance(start_addr, int):
                logging.warning(f"Skipping block '{block}' with invalid length/start address.")
                continue

            if reg_type == "ir":
                read_func = device.mbus_client.read_input_registers
            elif reg_type == "hr":
                read_func = device.mbus_client.read_holding_registers
            elif reg_type == "di":
                read_func = device.mbus_client.read_discrete_inputs
            elif reg_type == "co":
                read_func = device.mbus_client.read_coils
            else:
                logging.warning(f"Unknown register type: {reg_type}. Skipping block '{block}'.")
                continue

            data.append([])

            def robust_read(addr, chunk_size):
                for attempt in range(4):
                    try:
                        val = read_func(addr, chunk_size, slave=device.slave_id)
                        if val is None:
                            raise ValueError("Modbus read returned None.")
                        if hasattr(val, "isError") and val.isError():
                            raise ModbusIOException(f"Modbus read error on attempt {attempt + 1}")
                        if reg_type in ["ir", "hr"] and hasattr(val, "registers"):
                            return val
                        if reg_type in ["di", "co"] and hasattr(val, "bits"):
                            return val
                    except Exception as exc:
                        logging.debug(f"Read attempt {attempt + 1} failed for block '{block}': {exc}")
                    time.sleep(0.5)
                    if hasattr(device.mbus_client, "socket") and device.mbus_client.socket:
                        try:
                            if hasattr(device.mbus_client.socket, "reset_input_buffer"):
                                device.mbus_client.socket.reset_input_buffer()
                            else:
                                device.mbus_client.socket.flushInput()
                        except Exception:
                            pass
                return None

            remaining_length = length
            current_address = start_addr
            while remaining_length > 0:
                chunk_size = min(MAX_LENGTH, remaining_length)
                val = robust_read(current_address, chunk_size)
                if val is None:
                    raise ModbusIOException(f"Failed to read block '{block}' at address {current_address}")
                if reg_type in ["ir", "hr"]:
                    data[-1] += list(val.registers)
                else:
                    data[-1] += list(val.bits)
                remaining_length -= chunk_size
                current_address += chunk_size

        device.read_error = False
    except ModbusIOException as e:
        device.read_error = True
        raise e
    except Exception as e:
        device.read_error = True
        raise e

    return data

def getModbusData(device: Union[modbusRTUDevice, modbusTCPDevice]):
    modbusdata = {"read": [], "control": []}
    is_tcp = getattr(device, "comm_type", None) == ctrl.commType.modbus_tcp
    if not is_tcp or not is_client_open(device.mbus_client):
        if not device.connect():
            logging.warning(f"Failed to connect to device {getattr(device, 'device_id', 'N/A')}. Skipping read cycle.")
            return modbusdata
    try:
        if not device.device_connected:
            logging.error(f"Device {getattr(device, 'device_id', 'N/A')} is not connected after calling connect(). Aborting read.")
            return modbusdata

        modbusdata["read"] = getData(device.addr_map.get("map", {}), device)
        modbusdata["control"] = getData(device.ctrl_map.get("map", {}), device)

    except Exception as e:
        logging.error(f"An error occurred during data read for device {getattr(device, 'device_id', 'N/A')}: {e}. Triggering hard reset.")
        try:
            if hasattr(device, "hard_reset"):
                device.hard_reset()
        except Exception as exc:
            logging.error(f"hard_reset failed: {exc}")
        modbusdata["read"] = []
        modbusdata["control"] = []

    finally:
        if device.device_connected and isinstance(device, modbusRTUDevice):
            device.close_connection()

    return modbusdata
