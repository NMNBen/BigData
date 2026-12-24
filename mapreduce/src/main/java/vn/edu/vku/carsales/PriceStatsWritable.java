package vn.edu.vku.carsales;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.hadoop.io.Writable;

/**
 * Kiểu dữ liệu tự định nghĩa (Hadoop Writable – serialization, Chương 4) chứa thống kê
 * từng phần: count, sum, min, max. Các phép gộp có tính kết hợp, nên dùng được làm
 * Combiner (Chương 3), giảm mạnh lượng dữ liệu shuffle qua mạng.
 */
public class PriceStatsWritable implements Writable {

    private long count;
    private double sum;
    private double min;
    private double max;

    public PriceStatsWritable() {
        reset();
    }

    public final void reset() {
        count = 0;
        sum = 0;
        min = Double.POSITIVE_INFINITY;
        max = Double.NEGATIVE_INFINITY;
    }

    /** Khởi tạo từ một giá bán duy nhất. */
    public void set(double price) {
        count = 1;
        sum = price;
        min = price;
        max = price;
    }

    /** Gộp thống kê từng phần khác vào đối tượng này. */
    public void merge(PriceStatsWritable other) {
        count += other.count;
        sum += other.sum;
        min = Math.min(min, other.min);
        max = Math.max(max, other.max);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        out.writeLong(count);
        out.writeDouble(sum);
        out.writeDouble(min);
        out.writeDouble(max);
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        count = in.readLong();
        sum = in.readDouble();
        min = in.readDouble();
        max = in.readDouble();
    }

    public long getCount() { return count; }
    public double getMin() { return min; }
    public double getMax() { return max; }
    public double getAverage() { return count == 0 ? 0 : sum / count; }

    @Override
    public String toString() {
        return count + "\t" + getAverage() + "\t" + min + "\t" + max;
    }
}
