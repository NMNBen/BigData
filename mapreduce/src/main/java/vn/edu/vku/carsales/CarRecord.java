package vn.edu.vku.carsales;

import java.util.Arrays;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;

/**
 * Một bản ghi xe đã làm sạch (1 dòng TSV do spark/etl_clean.py ghi ra HDFS).
 *
 * Thứ tự cột (phải khớp với TSV_COLUMNS trong spark/common.py):
 * 0 id | 1 price | 2 year | 3 manufacturer | 4 model | 5 condition | 6 cylinders | 7 fuel |
 * 8 odometer | 9 title_status | 10 transmission | 11 drive | 12 type | 13 paint_color |
 * 14 state | 15 posting_year | 16 car_age | 17 seller_type (tùy chọn)
 */
public final class CarRecord {

    public static final int ID = 0, PRICE = 1, YEAR = 2, MANUFACTURER = 3, MODEL = 4, CONDITION = 5,
            CYLINDERS = 6, FUEL = 7, ODOMETER = 8, TITLE_STATUS = 9, TRANSMISSION = 10, DRIVE = 11,
            TYPE = 12, PAINT_COLOR = 13, STATE = 14, POSTING_YEAR = 15, CAR_AGE = 16, SELLER_TYPE = 17;
    /** Số cột tối thiểu (seller_type là tùy chọn). */
    public static final int NUM_FIELDS = 17;

    /** Các chiều (dimension) có thể dùng để gom nhóm trong PriceStatsJob. */
    public static final Set<String> DIMENSIONS = new HashSet<>(Arrays.asList(
            "manufacturer", "model", "year", "condition", "cylinders", "fuel", "title_status",
            "transmission", "drive", "type", "paint_color", "state",
            "odometer_bucket", "age_bucket", "price_bucket", "manufacturer_type", "seller_type"));

    private final String[] fields;
    private final double price;
    private final double odometer;
    private final int carAge;

    private CarRecord(String[] fields, double price, double odometer, int carAge) {
        this.fields = fields;
        this.price = price;
        this.odometer = odometer;
        this.carAge = carAge;
    }

    /** Phân tích một dòng TSV; trả về null nếu dòng bị lỗi định dạng. */
    public static CarRecord parse(String line) {
        String[] f = line.split("\t", -1);
        if (f.length < NUM_FIELDS) {
            return null;
        }
        try {
            double price = Double.parseDouble(f[PRICE]);
            Integer.parseInt(f[YEAR]);
            double odometer = Double.parseDouble(f[ODOMETER]);
            int carAge = Integer.parseInt(f[CAR_AGE]);
            if (price <= 0 || f[MANUFACTURER].isEmpty()) {
                return null;
            }
            return new CarRecord(f, price, odometer, carAge);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    public static void validateDimension(String name) {
        if (!DIMENSIONS.contains(name)) {
            throw new IllegalArgumentException("Dimension không hợp lệ: '" + name
                    + "'. Các giá trị hợp lệ: " + DIMENSIONS);
        }
    }

    /** Giá trị của bản ghi theo một chiều phân tích. */
    public String dimension(String name) {
        switch (name) {
            case "manufacturer": return fields[MANUFACTURER];
            case "model": return fields[MANUFACTURER] + " " + fields[MODEL];
            case "year": return fields[YEAR];
            case "condition": return fields[CONDITION];
            case "cylinders": return fields[CYLINDERS].isEmpty() ? "unknown" : fields[CYLINDERS];
            case "fuel": return fields[FUEL];
            case "title_status": return fields[TITLE_STATUS];
            case "transmission": return fields[TRANSMISSION];
            case "drive": return fields[DRIVE];
            case "type": return fields[TYPE];
            case "paint_color": return fields[PAINT_COLOR];
            case "state": return fields[STATE];
            case "odometer_bucket": return odometerBucket(odometer);
            case "age_bucket": return ageBucket(carAge);
            case "price_bucket": return priceBucket(price);
            case "manufacturer_type": return fields[MANUFACTURER] + "|" + fields[TYPE];
            case "seller_type":
                return fields.length > SELLER_TYPE && !fields[SELLER_TYPE].isEmpty() ? fields[SELLER_TYPE] : "unknown";
            default: throw new IllegalArgumentException("Dimension không hợp lệ: " + name);
        }
    }

    /** Nhóm số dặm theo khoảng 25.000 dặm, nhãn có số 0 đứng đầu để sắp xếp đúng. */
    static String odometerBucket(double odo) {
        long lo = ((long) (odo / 25000)) * 25000;
        if (lo >= 250000) {
            return "250k+";
        }
        return String.format(Locale.ROOT, "%03dk-%03dk", lo / 1000, (lo + 25000) / 1000);
    }

    static String ageBucket(int age) {
        if (age <= 1) return "00-01";
        if (age <= 3) return "02-03";
        if (age <= 5) return "04-05";
        if (age <= 8) return "06-08";
        if (age <= 12) return "09-12";
        if (age <= 17) return "13-17";
        return "18+";
    }

    static String priceBucket(double price) {
        long lo = ((long) (price / 5000)) * 5000;
        if (lo >= 60000) {
            return "60k+";
        }
        return String.format(Locale.ROOT, "%02dk-%02dk", lo / 1000, (lo + 5000) / 1000);
    }

    public double getPrice() { return price; }
    public String getManufacturer() { return fields[MANUFACTURER]; }
    public String getModel() { return fields[MODEL]; }
}
