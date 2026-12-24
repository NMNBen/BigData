/* Nhãn tiếng Việt cho tên trường và giá trị trong dữ liệu Craigslist */
window.L = (function () {
  const FIELDS = {
    manufacturer: "Hãng xe", model: "Dòng xe", model_top: "Dòng xe", year: "Năm sản xuất",
    condition: "Tình trạng", cylinders: "Số xi-lanh", cylinders_cat: "Số xi-lanh", fuel: "Nhiên liệu",
    odometer: "Số dặm đã đi", title_status: "Giấy tờ xe", transmission: "Hộp số", drive: "Dẫn động",
    type: "Kiểu dáng", paint_color: "Màu sơn", state: "Bang", seller_type: "Người bán",
    car_age: "Tuổi xe", odometer_bucket: "Nhóm số dặm", age_bucket: "Nhóm tuổi xe",
    price_bucket: "Khoảng giá", manufacturer_type: "Hãng × kiểu dáng",
  };

  const VALUES = {
    condition: { "new": "Mới", "like new": "Như mới", "excellent": "Rất tốt", "good": "Tốt", "fair": "Trung bình", "salvage": "Hư hỏng nặng" },
    fuel: { gas: "Xăng", diesel: "Dầu diesel", hybrid: "Hybrid", electric: "Điện", other: "Khác" },
    transmission: { automatic: "Số tự động", manual: "Số sàn", other: "Khác" },
    drive: { "4wd": "4 bánh (4WD)", fwd: "Cầu trước (FWD)", rwd: "Cầu sau (RWD)" },
    title_status: { clean: "Sạch (clean)", rebuilt: "Đã phục hồi (rebuilt)", salvage: "Xe tai nạn (salvage)", lien: "Đang thế chấp (lien)", missing: "Mất giấy (missing)", "parts only": "Chỉ bán linh kiện" },
    seller_type: { dealer: "Đại lý", owner: "Chủ xe tự bán" },
    type: { sedan: "Sedan", suv: "SUV", pickup: "Bán tải (pickup)", truck: "Xe tải", coupe: "Coupe", hatchback: "Hatchback", wagon: "Wagon", van: "Van", "mini-van": "Minivan", convertible: "Mui trần", offroad: "Địa hình", bus: "Xe buýt", other: "Khác" },
    paint_color: { white: "Trắng", black: "Đen", silver: "Bạc", grey: "Xám", blue: "Xanh dương", red: "Đỏ", green: "Xanh lá", brown: "Nâu", yellow: "Vàng", orange: "Cam", purple: "Tím", custom: "Màu tùy chỉnh" },
    cylinders_cat: { "3": "3 xi-lanh", "4": "4 xi-lanh", "5": "5 xi-lanh", "6": "6 xi-lanh", "8": "8 xi-lanh", "10": "10 xi-lanh", "12": "12 xi-lanh" },
  };
  VALUES.cylinders = VALUES.cylinders_cat;

  const STATES = {
    al: "Alabama", ak: "Alaska", az: "Arizona", ar: "Arkansas", ca: "California", co: "Colorado", ct: "Connecticut",
    de: "Delaware", dc: "Washington D.C.", fl: "Florida", ga: "Georgia", hi: "Hawaii", id: "Idaho", il: "Illinois",
    in: "Indiana", ia: "Iowa", ks: "Kansas", ky: "Kentucky", la: "Louisiana", me: "Maine", md: "Maryland",
    ma: "Massachusetts", mi: "Michigan", mn: "Minnesota", ms: "Mississippi", mo: "Missouri", mt: "Montana",
    ne: "Nebraska", nv: "Nevada", nh: "New Hampshire", nj: "New Jersey", nm: "New Mexico", ny: "New York",
    nc: "North Carolina", nd: "North Dakota", oh: "Ohio", ok: "Oklahoma", or: "Oregon", pa: "Pennsylvania",
    ri: "Rhode Island", sc: "South Carolina", sd: "South Dakota", tn: "Tennessee", tx: "Texas", ut: "Utah",
    vt: "Vermont", va: "Virginia", wa: "Washington", wv: "West Virginia", wi: "Wisconsin", wy: "Wyoming",
  };
  VALUES.state = STATES;

  /* Bản đồ dạng lưới ô (tile grid) của 50 bang + DC: [cột, hàng] */
  const TILES = {
    ak: [0, 0], me: [11, 0],
    wi: [6, 1], vt: [10, 1], nh: [11, 1],
    wa: [1, 2], id: [2, 2], mt: [3, 2], nd: [4, 2], mn: [5, 2], il: [6, 2], mi: [7, 2], ny: [9, 2], ma: [10, 2],
    or: [1, 3], nv: [2, 3], wy: [3, 3], sd: [4, 3], ia: [5, 3], in: [6, 3], oh: [7, 3], pa: [8, 3], nj: [9, 3], ct: [10, 3], ri: [11, 3],
    ca: [1, 4], ut: [2, 4], co: [3, 4], ne: [4, 4], mo: [5, 4], ky: [6, 4], wv: [7, 4], va: [8, 4], md: [9, 4], de: [10, 4],
    az: [2, 5], nm: [3, 5], ks: [4, 5], ar: [5, 5], tn: [6, 5], nc: [7, 5], sc: [8, 5], dc: [9, 5],
    ok: [4, 6], la: [5, 6], ms: [6, 6], al: [7, 6], ga: [8, 6],
    hi: [0, 7], tx: [4, 7], fl: [9, 7],
  };

  function field(f) { return FIELDS[f] || f; }
  function value(f, v) {
    if (v === null || v === undefined || v === "") return "Không rõ";
    if (v === "unknown") return "Không rõ";
    if (v === "other" && f === "model_top") return "Dòng xe khác";
    const m = VALUES[f];
    if (m && m[String(v).toLowerCase()]) return m[String(v).toLowerCase()];
    if (f === "manufacturer" || f === "model" || f === "model_top") return titleCase(String(v));
    return String(v);
  }
  /* "bmw" -> "BMW", "cr-v" -> "CR-V", "mercedes-benz" -> "Mercedes-Benz", "3 series" -> "3 Series" */
  function titleCase(s) {
    return s.split(/([\s-])/).map(t => {
      if (/^[\s-]$/.test(t) || !t) return t;
      return t.length <= 3 ? t.toUpperCase() : t.charAt(0).toUpperCase() + t.slice(1);
    }).join("");
  }
  return { FIELDS, VALUES, STATES, TILES, field, value, titleCase };
})();
