#
# needs python3 (>= 3.10) and python3-venv
#

TARGET = tuyatomqtt
HOSTNAME = $(shell hostname)
CFG_SRC := $(if $(wildcard $(TARGET).$(HOSTNAME).cfg),$(TARGET).$(HOSTNAME).cfg,$(TARGET).cfg)
VENV = .venv
STATE_DIR = /var/lib/$(TARGET)

##

all: $(VENV)
$(VENV): requirements.txt
	python3 -m venv $(VENV)
	$(VENV)/bin/pip install -q --upgrade pip
	$(VENV)/bin/pip install -q -r requirements.txt
	touch $(VENV)
clean:
	rm -rf $(VENV) __pycache__
lint: $(VENV)
	$(VENV)/bin/python -m py_compile $(TARGET).py
test: $(VENV)
	$(VENV)/bin/python -u $(TARGET).py --config $(CFG_SRC) --debug true
# once: the Tuya IoT platform project's API key (the tinytuya wizard's tinytuya.json), kept root only
cloud:
	@test -n "$(FROM)" || { echo "make cloud FROM=<tinytuya.json>"; exit 1; }
	install -d -m 700 $(STATE_DIR)
	install -m 600 $(FROM) $(STATE_DIR)/cloud.json
# the account's devices, their keys and data points, from the cloud (again when one's added or paired anew); kept root only
sync: $(VENV)
	$(VENV)/bin/python -u $(TARGET).py --config $(CFG_SRC) --sync
.PHONY: all clean lint test cloud sync

##

DEFAULT_DIR = /etc/default
SYSTEMD_DIR = /etc/systemd/system
define install_systemd_service
	-systemctl disable $(2) 2>/dev/null || true
	cp $(1).service $(SYSTEMD_DIR)/$(2).service
	systemctl daemon-reload
	systemctl enable $(2)
	systemctl restart $(2) || echo "Warning: Failed to start $(2)"
endef
install_systemd_service: $(TARGET).service
	$(call install_systemd_service,$(TARGET),$(TARGET))
install_default: $(CFG_SRC)
	@echo "installing config from $(CFG_SRC)"
	install -m 644 $(CFG_SRC) $(DEFAULT_DIR)/$(TARGET)
install: $(VENV) install_default install_systemd_service
restart:
	systemctl restart $(TARGET)
.PHONY: install install_default install_systemd_service restart
