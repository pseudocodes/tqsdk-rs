#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OptionClass {
    Call,
    Put,
}

impl OptionClass {
    fn sign(self) -> f64 {
        match self {
            OptionClass::Call => 1.0,
            OptionClass::Put => -1.0,
        }
    }
}

fn cdf(x: f64) -> f64 {
    if x.is_nan() {
        return f64::NAN;
    }
    let z = x.abs() / std::f64::consts::SQRT_2;
    let tail = if z < 2.0 {
        0.5 * (1.0 - erf(z))
    } else {
        0.5 * erfc_cf(z)
    };
    if x >= 0.0 { 1.0 - tail } else { tail }
}

fn pdf(x: f64) -> f64 {
    (-0.5 * x * x).exp() / (2.0 * std::f64::consts::PI).sqrt()
}

fn erf(z: f64) -> f64 {
    let (mut sum, mut term, mut n) = (z, z, 0.0);
    while term > sum * 1e-17 {
        term *= 2.0 * z * z / (2.0 * n + 3.0);
        sum += term;
        n += 1.0;
    }
    2.0 / std::f64::consts::PI.sqrt() * (-z * z).exp() * sum
}

fn erfc_cf(z: f64) -> f64 {
    let tiny = 1e-300;
    let (mut f, mut c, mut d) = (z, z, 0.0);
    for n in 1..300 {
        let a = n as f64 / 2.0;
        d = z + a * d;
        d = if d.abs() < tiny { tiny } else { d };
        c = z + a / c;
        c = if c.abs() < tiny { tiny } else { c };
        d = 1.0 / d;
        let delta = c * d;
        f *= delta;
        if (delta - 1.0).abs() < 1e-16 {
            break;
        }
    }
    (-z * z).exp() / (std::f64::consts::PI.sqrt() * f)
}

fn d1(s: f64, k: f64, r: f64, v: f64, t: f64) -> f64 {
    if v <= 0.0 || t <= 0.0 || v.is_nan() || t.is_nan() {
        return f64::NAN;
    }
    ((s / k).ln() + (r + 0.5 * v * v) * t) / (v * t.sqrt())
}

pub fn bs_price(s: f64, k: f64, r: f64, v: f64, t: f64, class: OptionClass) -> f64 {
    let o = class.sign();
    let d1 = d1(s, k, r, v, t);
    let d2 = d1 - v * t.sqrt();
    o * (s * cdf(o * d1) - k * (-r * t).exp() * cdf(o * d2))
}

pub fn delta(s: f64, k: f64, r: f64, v: f64, t: f64, class: OptionClass) -> f64 {
    let o = class.sign();
    o * cdf(o * d1(s, k, r, v, t))
}

pub fn gamma(s: f64, k: f64, r: f64, v: f64, t: f64) -> f64 {
    pdf(d1(s, k, r, v, t)) / (s * v * t.sqrt())
}

pub fn theta(s: f64, k: f64, r: f64, v: f64, t: f64, class: OptionClass) -> f64 {
    let o = class.sign();
    let d1 = d1(s, k, r, v, t);
    let d2 = d1 - v * t.sqrt();
    -v * s * pdf(d1) / (2.0 * t.sqrt()) - o * r * k * (-r * t).exp() * cdf(o * d2)
}

pub fn vega(s: f64, k: f64, r: f64, v: f64, t: f64) -> f64 {
    s * t.sqrt() * pdf(d1(s, k, r, v, t))
}

pub fn rho(s: f64, k: f64, r: f64, v: f64, t: f64, class: OptionClass) -> f64 {
    let o = class.sign();
    let d1 = d1(s, k, r, v, t);
    let d2 = d1 - v * t.sqrt();
    o * k * t * (-r * t).exp() * cdf(o * d2)
}

pub fn implied_volatility(
    s: f64,
    option_price: f64,
    k: f64,
    r: f64,
    init_v: f64,
    t: f64,
    class: OptionClass,
) -> f64 {
    let o = class.sign();
    let lower = o * (s - k * (-r * t).exp());
    if option_price < lower || t <= 0.0 {
        return f64::NAN;
    }
    let mut x = init_v;
    let step = |x: f64| {
        let y = bs_price(s, k, r, x, t, class);
        let vega = vega(s, k, r, x, t);
        let diff = if vega.is_nan() || vega < 1e-8 {
            f64::NAN
        } else {
            (option_price - y) / vega
        };
        (y, diff)
    };
    let (mut y, mut diff) = step(x);
    while !((option_price - y).abs() < 1e-8 || diff.is_nan()) {
        x = if x + diff < 0.0 {
            x / 2.0
        } else if diff > x / 2.0 {
            x * 1.5
        } else {
            x + diff
        };
        (y, diff) = step(x);
    }
    x
}

pub fn years_to_expiry(now_ns: i64, expire_ns: i64) -> f64 {
    let seconds = (expire_ns - now_ns).div_euclid(1_000_000_000);
    let (days, rest) = (seconds.div_euclid(86_400), seconds.rem_euclid(86_400));
    (days * 86_400 + rest) as f64 / (360.0 * 86_400.0)
}
