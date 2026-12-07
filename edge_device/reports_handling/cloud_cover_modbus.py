import json
import math
import os
import struct
import threading

from pymodbus.datastore import ModbusSequentialDataBlock, ModbusSlaveContext, ModbusServerContext
from pymodbus.server import StartTcpServer


class CloudCoverModbusServer:
    def __init__(self, config_path):
        self.config_path = config_path
        self.config_mtime = 0
        self.config = {}
        self.lock = threading.Lock()
        self.value = None
        self.context = None
        self.store = None
        self.unit_id = 50
        self.address = 100
        self.validity_address = 102

    def _load_config(self):
        mtime = os.path.getmtime(self.config_path)
        if mtime != self.config_mtime:
            with open(self.config_path) as config_file:
                self.config = json.load(config_file).get("modbus_tcp", {})
            self.unit_id = int(self.config.get("unit_id", 50))
            self.address = int(self.config.get("address", 100))
            self.validity_address = int(self.config.get("validity_address", self.address + 2))
            self.config_mtime = mtime

    def _serve(self):
        self._load_config()
        cfg = self.config
        if not cfg.get("enabled", False):
            return
        self.store = ModbusSequentialDataBlock(0, [0] * 50000)
        slave = ModbusSlaveContext(ir=self.store)
        self.context = ModbusServerContext(slaves={self.unit_id: slave}, single=False)
        StartTcpServer(
            context=self.context,
            address=(cfg.get("bind_ip", "0.0.0.0"), int(cfg.get("port", 502)))
        )

    def run(self):
        try:
            self._serve()
        except Exception as e:
            print(f"[CLOUD COVER MODBUS] Server stopped: {e}")


def update_server_register(server, cloud_cover, valid=False):
    if server is None:
        return
    cfg = server.config
    scaled = None if cloud_cover is None else max(0, min(100, float(cloud_cover))) * float(cfg.get("scale", 1.0))
    if scaled is None or not math.isfinite(scaled):
        registers = [0, 0]
    else:
        registers = list(struct.unpack(">HH", struct.pack(">f", scaled)))
    with server.lock:
        if server.store is not None:
            server.store.setValues(server.address, registers)
            server.store.setValues(server.validity_address, [1 if valid else 0])
            server.value = cloud_cover





'''import json
import math
import os
import struct
import threading

from pymodbus.datastore import ModbusSequentialDataBlock, ModbusSlaveContext, ModbusServerContext
from pymodbus.server import StartTcpServer


class CloudCoverModbusServer:
    def __init__(self, config_path):
        self.config_path = config_path
        self.config_mtime = 0
        self.config = {}
        self.lock = threading.Lock()
        self.value = None
        self.context = None
        self.store = None
        self.unit_id = 50
        self.address = 100

    def _load_config(self):
        mtime = os.path.getmtime(self.config_path)
        if mtime != self.config_mtime:
            with open(self.config_path) as config_file:
                self.config = json.load(config_file).get("modbus_tcp", {})
            self.unit_id = int(self.config.get("unit_id", 50))
            self.address = int(self.config.get("address", 100))
            self.config_mtime = mtime

    def _serve(self):
        self._load_config()
        cfg = self.config
        if not cfg.get("enabled", False):
            return
        self.store = ModbusSequentialDataBlock(0, [0] * 50000)
        slave = ModbusSlaveContext(ir=self.store)
        self.context = ModbusServerContext(slaves={self.unit_id: slave}, single=False)
        StartTcpServer(
            context=self.context,
            address=(cfg.get("bind_ip", "0.0.0.0"), int(cfg.get("port", 502)))
        )

    def run(self):
        try:
            self._serve()
        except Exception as e:
            print(f"[CLOUD COVER MODBUS] Server stopped: {e}")


def update_server_register(server, cloud_cover):
    if server is None:
        return
    cfg = server.config
    scaled = None if cloud_cover is None else max(0, min(100, float(cloud_cover))) * float(cfg.get("scale", 1.0))
    if scaled is None or not math.isfinite(scaled):
        registers = [0, 0]
    else:
        registers = list(struct.unpack(">HH", struct.pack(">f", scaled)))
    with server.lock:
        if server.store is not None:
            server.store.setValues(server.address, registers)
            server.value = cloud_cover
'''





'''import json
import math
import os
import struct
import threading

from pymodbus.datastore import ModbusSequentialDataBlock, ModbusSlaveContext, ModbusServerContext
from pymodbus.server import StartTcpServer


class CloudCoverModbusServer:
    def __init__(self, config_path):
        self.config_path = config_path
        self.config_mtime = 0
        self.config = {}
        self.lock = threading.Lock()
        self.value = None
        self.context = None
        self.store = None
        self.unit_id = 50
        self.address = 100

    def _load_config(self):
        mtime = os.path.getmtime(self.config_path)
        if mtime != self.config_mtime:
            with open(self.config_path) as config_file:
                self.config = json.load(config_file).get("modbus_tcp", {})
            self.unit_id = int(self.config.get("unit_id", 50))
            self.address = int(self.config.get("address", 100))
            self.config_mtime = mtime

    def _serve(self):
        self._load_config()
        cfg = self.config
        if not cfg.get("enabled", False):
            return
        self.store = ModbusSequentialDataBlock(0, [0] * 50000)
        slave = ModbusSlaveContext(ir=self.store)
        self.context = ModbusServerContext(slaves={self.unit_id: slave}, single=False)
        StartTcpServer(
            context=self.context,
            address=(cfg.get("bind_ip", "0.0.0.0"), int(cfg.get("port", 502)))
        )

    def run(self):
        try:
            self._serve()
        except Exception as e:
            print(f"[CLOUD COVER MODBUS] Server stopped: {e}")


def update_server_register(server, cloud_cover):
    if server is None:
        return
    cfg = server.config
    scaled = None if cloud_cover is None else max(0, min(100, float(cloud_cover))) * float(cfg.get("scale", 1.0))
    if scaled is None or not math.isfinite(scaled):
        registers = [0, 0]
    else:
        registers = list(struct.unpack(">HH", struct.pack(">f", scaled)))
    with server.lock:
        if server.store is not None:
            server.store.setValues(server.address, registers)
            server.value = cloud_cover
'''
