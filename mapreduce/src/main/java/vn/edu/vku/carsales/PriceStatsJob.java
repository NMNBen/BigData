package vn.edu.vku.carsales;

import java.io.IOException;
import java.util.Locale;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * Job 1: thống kê giá bán (số tin, giá trung bình, min, max) theo NHIỀU chiều chỉ với MỘT lần
 * đọc dữ liệu. Với mỗi bản ghi, mapper phát ra 1 cặp cho mỗi chiều:
 *   key = "dimension \t value", value = PriceStatsWritable(giá)
 *
 * Cách chạy:
 *   hadoop jar carsales-mr.jar pricestats [-D carsales.reducers=N] in out dim1,dim2,...
 * Kết quả (TSV): dimension, value, count, avg_price, min_price, max_price
 */
public class PriceStatsJob extends Configured implements Tool {

    public static final String DIMENSIONS_KEY = "carsales.dimensions";

    /** Hadoop Counters: đếm số bản ghi hợp lệ và lỗi (xem trên JobHistory UI). */
    public enum RecordCounter { VALID, MALFORMED }

    public static class StatsMapper extends Mapper<LongWritable, Text, Text, PriceStatsWritable> {
        private String[] dimensions;
        private final Text outKey = new Text();
        private final PriceStatsWritable outValue = new PriceStatsWritable();

        @Override
        protected void setup(Context context) {
            dimensions = context.getConfiguration().getTrimmedStrings(DIMENSIONS_KEY);
        }

        @Override
        protected void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            CarRecord record = CarRecord.parse(line.toString());
            if (record == null) {
                context.getCounter(RecordCounter.MALFORMED).increment(1);
                return;
            }
            context.getCounter(RecordCounter.VALID).increment(1);
            outValue.set(record.getPrice());
            for (String dim : dimensions) {
                outKey.set(dim + "\t" + record.dimension(dim));
                context.write(outKey, outValue);
            }
        }
    }

    /** Combiner = "mini-reducer" chạy ngay trên node của mapper. */
    public static class StatsCombiner extends Reducer<Text, PriceStatsWritable, Text, PriceStatsWritable> {
        private final PriceStatsWritable acc = new PriceStatsWritable();

        @Override
        protected void reduce(Text key, Iterable<PriceStatsWritable> values, Context context)
                throws IOException, InterruptedException {
            acc.reset();
            for (PriceStatsWritable v : values) {
                acc.merge(v);
            }
            context.write(key, acc);
        }
    }

    public static class StatsReducer extends Reducer<Text, PriceStatsWritable, Text, Text> {
        private final PriceStatsWritable acc = new PriceStatsWritable();
        private final Text outValue = new Text();

        @Override
        protected void reduce(Text key, Iterable<PriceStatsWritable> values, Context context)
                throws IOException, InterruptedException {
            acc.reset();
            for (PriceStatsWritable v : values) {
                acc.merge(v);
            }
            outValue.set(String.format(Locale.ROOT, "%d\t%.2f\t%.0f\t%.0f",
                    acc.getCount(), acc.getAverage(), acc.getMin(), acc.getMax()));
            context.write(key, outValue);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 3) {
            System.err.println("Cách dùng: pricestats <input> <output> <dim1,dim2,...>");
            System.err.println("Dimensions: " + CarRecord.DIMENSIONS);
            return 2;
        }
        Configuration conf = getConf();
        conf.set(DIMENSIONS_KEY, args[2]);
        for (String dim : conf.getTrimmedStrings(DIMENSIONS_KEY)) {
            CarRecord.validateDimension(dim);
        }

        Job job = Job.getInstance(conf, "CarSales - PriceStats [" + args[2] + "]");
        job.setJarByClass(PriceStatsJob.class);

        job.setMapperClass(StatsMapper.class);
        job.setCombinerClass(StatsCombiner.class);
        job.setReducerClass(StatsReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(PriceStatsWritable.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Mặc định 2 reducer (minh họa "multiple reducers"), đổi bằng -D carsales.reducers=N
        job.setNumReduceTasks(conf.getInt("carsales.reducers", 2));

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new PriceStatsJob(), args));
    }
}
