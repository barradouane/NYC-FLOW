import re
from math import atan, atan2, cos, degrees, hypot, log, pi, radians, sin, sqrt, tan


class LambertConformalConic:
    def __init__(self, wkt: str):
        if "Lambert_Conformal_Conic" not in wkt or "1983" not in wkt:
            raise ValueError("Expected the official NAD83 Lambert Conformal Conic projection")
        parameters = {
            name.lower(): float(value)
            for name, value in re.findall(r'PARAMETER\["([^"]+)",\s*([-\d.eE+]+)\]', wkt)
        }
        spheroid = re.search(r'SPHEROID\["[^"]+",\s*([-\d.eE+]+),\s*([-\d.eE+]+)', wkt)
        units = re.findall(r'UNIT\["[^"]+",\s*([-\d.eE+]+)', wkt)
        if not spheroid or not units:
            raise ValueError("Missing ellipsoid or projected units")
        self.a = float(spheroid[1])
        flattening = 1 / float(spheroid[2])
        self.e = sqrt(2 * flattening - flattening * flattening)
        self.unit = float(units[-1])
        self.false_easting = parameters["false_easting"]
        self.false_northing = parameters["false_northing"]
        self.longitude_origin = radians(parameters["central_meridian"])
        first = radians(parameters["standard_parallel_1"])
        second = radians(parameters["standard_parallel_2"])
        origin = radians(parameters["latitude_of_origin"])
        self.n = (log(self.m(first)) - log(self.m(second))) / (
            log(self.t(first)) - log(self.t(second))
        )
        self.factor = self.m(first) / (self.n * self.t(first) ** self.n)
        self.rho_origin = self.a * self.factor * self.t(origin) ** self.n

    def m(self, latitude: float) -> float:
        return cos(latitude) / sqrt(1 - self.e * self.e * sin(latitude) ** 2)

    def t(self, latitude: float) -> float:
        esin = self.e * sin(latitude)
        return tan(pi / 4 - latitude / 2) / ((1 - esin) / (1 + esin)) ** (self.e / 2)

    def transform(self, easting: float, northing: float) -> list[float]:
        x = (easting - self.false_easting) * self.unit
        y = self.rho_origin - (northing - self.false_northing) * self.unit
        rho = hypot(x, y)
        theta = atan2(x, y)
        t = (rho / (self.a * self.factor)) ** (1 / self.n)
        latitude = pi / 2 - 2 * atan(t)
        for _ in range(12):
            esin = self.e * sin(latitude)
            updated = pi / 2 - 2 * atan(t * ((1 - esin) / (1 + esin)) ** (self.e / 2))
            if abs(updated - latitude) < 1e-13:
                latitude = updated
                break
            latitude = updated
        return [degrees(self.longitude_origin + theta / self.n), degrees(latitude)]
