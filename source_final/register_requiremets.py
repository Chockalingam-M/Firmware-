{
    "UPS": {
        "function_code": 3,
        "registers": [
            {
                "name": "Manufacturer ID",
                "address": 1003,
                "count": 7,
                "type": "ascii"
            },
            {
                "name": "Input Phase",
                "address": 1012,
                "count": 1,
                "type": "uint16"
            },
            {
                "name": "Output Rated VA",
                "address": 1017,
                "count": 2,
                "type": "uint32"
            },
            {
                "name": "UPS Working Status",
                "address": 170,
                "count": 23,
                "type": "block"
            },
            {
                "name": "UPS Mode",
                "address": 208,
                "count": 1,
                "type": "mode"
            }
        ]
    },
    "Energy Meter": {
        "function_code": 4,
        "blocks": [
            {
                "block_name": "Measurement Block",
                "address": 0,
                "count": 88
            },
            {
                "block_name": "Runtime Block",
                "address": 300,
                "count": 7
            }
        ],
        "fields": [
            {
                "name": "Frequency",
                "block": "Measurement Block",
                "index": 0,
                "type": "float32"
            },
            {
                "name": "Power Factor",
                "block": "Measurement Block",
                "index": 8,
                "type": "float32"
            },
            {
                "name": "Voltage L1",
                "block": "Measurement Block",
                "index": 10,
                "type": "float32"
            },
            {
                "name": "Current L1",
                "block": "Measurement Block",
                "index": 24,
                "type": "float32"
            },
            {
                "name": "Active Power",
                "block": "Measurement Block",
                "index": 40,
                "type": "float32"
            },
            {
                "name": "EB Energy",
                "block": "Measurement Block",
                "index": 64,
                "type": "float32"
            },
            {
                "name": "DG Energy",
                "block": "Measurement Block",
                "index": 66,
                "type": "float32"
            },
            {
                "name": "Power Source",
                "block": "Measurement Block",
                "index": 86,
                "type": "float32"
            },
            {
                "name": "Power Interrupts",
                "block": "Runtime Block",
                "index": 6,
                "type": "uint16"
            }
        ]
    },
    "Energy Meter - Multispan": {
        "function_code": 3,
        "blocks": [
            {
                "block_name": "Measurement Block",
                "address": 0,
                "count": 100
            }
        ],
        "fields": [
            {
                "name": "Total kWh",
                "block": "Measurement Block",
                "index": 0,
                "type": "float32"
            },
            {
                "name": "Total kVAh",
                "block": "Measurement Block",
                "index": 4,
                "type": "float32"
            },
            {
                "name": "Voltage L1-N",
                "block": "Measurement Block",
                "index": 12,
                "type": "float32"
            },
            {
                "name": "Current L1",
                "block": "Measurement Block",
                "index": 36,
                "type": "float32"
            },
            {
                "name": "Total Active Power",
                "block": "Measurement Block",
                "index": 58,
                "type": "float32"
            },
            {
                "name": "Power Factor",
                "block": "Measurement Block",
                "index": 96,
                "type": "float32"
            },
            {
                "name": "Frequency",
                "block": "Measurement Block",
                "index": 98,
                "type": "float32"
            }
        ]
    }
}
