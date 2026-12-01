"""A synthetic but realistic smart-meter fleet for a mid-sized city.

40 buildings, six kinds. Each building's demand follows the daily shape of its
kind (offices peak in working hours, homes in the morning and evening,
hospitals and data centers stay high around the clock). On top of that come
heating load when it is cold, a per-building size factor, and autocorrelated
noise (AR(1)), so consecutive readings from one meter look like a real series
rather than independent random draws.

Time runs on an accelerated clock (default 60x: one real second = one
simulated minute), so a full day of demand plays out in 24 real minutes and
the dashboard shows real daily curves during a short demo.

Faults are injected now and then and flagged in `fault_injected`. That field
is ground truth for evaluating the anomaly detector; the detector never reads it.
  - SURGE:  equipment fault, demand jumps 2.2-3.5x for 1-3 readings
  - OUTAGE: breaker trips, power and voltage drop to ~0 for 2-4 readings
"""

import math
import random
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

NEIGHBORHOODS = ["Downtown", "Northgate", "Southpoint", "Eastside", "University Park"]

# kind: (count, base kW, daily profile function of hour -> 0..1 multiplier of peak, peak kW, heating sensitivity kW/°C)
def _bump(h, center, width):
    d = min(abs(h - center), 24 - abs(h - center))
    return math.exp(-(d / width) ** 2)


PROFILES = {
    # homes: morning and evening peaks, low midday and overnight
    "residential": (12, 18.0, lambda h: 0.25 + 0.45 * _bump(h, 7.5, 1.5) + 0.75 * _bump(h, 19.5, 2.5), 60.0, 1.6),
    # offices: plateau 8-18, near base at night
    "office":      (8, 25.0, lambda h: 0.1 + 0.9 / (1 + math.exp(-(h - 8) * 2)) / (1 + math.exp((h - 18) * 2)), 210.0, 2.5),
    # retail: 10-21 opening hours
    "retail":      (7, 12.0, lambda h: 0.08 + 0.92 / (1 + math.exp(-(h - 10) * 1.6)) / (1 + math.exp((h - 21) * 2.0)), 120.0, 1.2),
    # schools: 8-15
    "school":      (5, 8.0, lambda h: 0.05 + 0.95 / (1 + math.exp(-(h - 7.5) * 1.4)) / (1 + math.exp((h - 15.5) * 1.8)), 160.0, 2.0),
    # hospitals: high all day, modest daytime lift
    "hospital":    (4, 320.0, lambda h: 0.75 + 0.25 * _bump(h, 13, 5), 450.0, 3.0),
    # data centers: flat, tiny diurnal cooling swing
    "data_center": (4, 780.0, lambda h: 0.96 + 0.04 * _bump(h, 15, 4), 820.0, 0.0),
}


def outdoor_temp_c(sim: datetime) -> float:
    """Late-November day: coldest ~5am (2°C), warmest ~3pm (13°C)."""
    h = sim.hour + sim.minute / 60
    return 7.5 + 5.5 * math.sin((h - 9) / 24 * 2 * math.pi)


@dataclass
class Meter:
    meter_id: str
    building_type: str
    neighborhood: str
    size: float
    noise: float = 0.0
    fault_kind: str | None = None
    fault_left: int = 0
    fault_factor: float = 1.0
    phase: float = field(default_factory=random.random)  # staggers reporting times

    def reading(self, now: datetime, sim: datetime) -> dict:
        _, base, profile, peak, heat_k = PROFILES[self.building_type]
        h = sim.hour + sim.minute / 60
        temp = outdoor_temp_c(sim) + random.gauss(0, 0.3)

        expected = base + (peak - base) * profile(h) + heat_k * max(0.0, 15 - temp)
        # AR(1) noise: today's wobble carries into the next reading
        self.noise = 0.85 * self.noise + random.gauss(0, 0.035)
        power = expected * self.size * (1 + self.noise)

        # maybe start a fault
        if self.fault_left == 0:
            r = random.random()
            if r < 0.0045:
                self.fault_kind, self.fault_left = "SURGE", random.randint(1, 3)
                self.fault_factor = random.uniform(2.2, 3.5)
            elif r < 0.0065:
                self.fault_kind, self.fault_left = "OUTAGE", random.randint(2, 4)

        faulted = self.fault_left > 0
        voltage = random.gauss(240, 1.2) - 0.004 * power  # small sag under heavy load
        if faulted:
            self.fault_left -= 1
            if self.fault_kind == "SURGE":
                power *= self.fault_factor
                voltage -= random.uniform(4, 9)
            else:
                power = random.uniform(0, 0.4)
                voltage = random.uniform(0, 3)

        return {
            "reading_id": uuid.uuid4().hex,
            "meter_id": self.meter_id,
            "building_type": self.building_type,
            "neighborhood": self.neighborhood,
            "timestamp": now.isoformat(timespec="milliseconds"),
            "sim_time": sim.replace(tzinfo=None).isoformat(timespec="seconds"),
            "power_kw": round(max(power, 0.0), 2),
            "voltage_v": round(max(voltage, 0.0), 1),
            "outdoor_temp_c": round(temp, 1),
            "fault_injected": faulted,
        }


def build_fleet(seed: int = 7) -> list[Meter]:
    rng = random.Random(seed)  # same fleet every run; readings stay random
    fleet = []
    for kind, (count, *_rest) in PROFILES.items():
        for i in range(count):
            fleet.append(
                Meter(
                    meter_id=f"MTR-{kind[:3].upper()}-{i + 1:02d}",
                    building_type=kind,
                    neighborhood=rng.choice(NEIGHBORHOODS),
                    size=rng.lognormvariate(0, 0.25),
                )
            )
    return fleet


class SimClock:
    """Maps real time to an accelerated simulated local time."""

    def __init__(self, speed: float, start_hour: float):
        self.speed = speed
        self.real_start = datetime.now(timezone.utc)
        today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        self.sim_start = today + timedelta(hours=start_hour)

    def now(self) -> tuple[datetime, datetime]:
        real = datetime.now(timezone.utc)
        sim = self.sim_start + (real - self.real_start) * self.speed
        return real, sim
