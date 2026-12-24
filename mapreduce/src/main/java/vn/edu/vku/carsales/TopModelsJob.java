package vn.edu.vku.carsales;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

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
 * Job 2: Top-N dòng xe được rao bán nhiều nhất của từng hãng.
 *   map:     (manufacturer, "model \t 1")
 *   combine: gộp số lượng theo model ngay trên node map -> (manufacturer, "model \t count")
 *   reduce:  cộng dồn, sắp xếp, giữ N dòng xe đứng đầu
 *
 * Cách chạy: hadoop jar carsales-mr.jar topmodels <input> <output> [N=10]
 * Kết quả (TSV): manufacturer, rank, model, listings, manufacturer_total
 */
public class TopModelsJob extends Configured implements Tool {

    public static final String TOP_N_KEY = "carsales.topN";

    public static class ModelMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outKey = new Text();
        private final Text outValue = new Text();

        @Override
        protected void map(LongWritable offset, Text line, Context context)
                throws IOException, InterruptedException {
            CarRecord record = CarRecord.parse(line.toString());
            if (record == null || record.getModel().isEmpty() || "unknown".equals(record.getModel())) {
                return;
            }
            outKey.set(record.getManufacturer());
            outValue.set(record.getModel() + "\t1");
            context.write(outKey, outValue);
        }
    }

    /** Cộng số lượng theo model (dùng chung cho combiner và bước đầu của reducer). */
    static Map<String, Long> countModels(Iterable<Text> values) {
        Map<String, Long> counts = new HashMap<>();
        for (Text v : values) {
            String s = v.toString();
            int tab = s.lastIndexOf('\t');
            String model = s.substring(0, tab);
            long n = Long.parseLong(s.substring(tab + 1));
            counts.merge(model, n, Long::sum);
        }
        return counts;
    }

    public static class ModelCombiner extends Reducer<Text, Text, Text, Text> {
        private final Text outValue = new Text();

        @Override
        protected void reduce(Text manufacturer, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            for (Map.Entry<String, Long> e : countModels(values).entrySet()) {
                outValue.set(e.getKey() + "\t" + e.getValue());
                context.write(manufacturer, outValue);
            }
        }
    }

    public static class TopNReducer extends Reducer<Text, Text, Text, Text> {
        private int topN;
        private final Text outValue = new Text();

        @Override
        protected void setup(Context context) {
            topN = context.getConfiguration().getInt(TOP_N_KEY, 10);
        }

        @Override
        protected void reduce(Text manufacturer, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            Map<String, Long> counts = countModels(values);
            long total = 0;
            for (long n : counts.values()) {
                total += n;
            }
            List<Map.Entry<String, Long>> entries = new ArrayList<>(counts.entrySet());
            entries.sort((a, b) -> {
                int c = Long.compare(b.getValue(), a.getValue());
                return c != 0 ? c : a.getKey().compareTo(b.getKey());
            });
            for (int i = 0; i < Math.min(topN, entries.size()); i++) {
                Map.Entry<String, Long> e = entries.get(i);
                outValue.set((i + 1) + "\t" + e.getKey() + "\t" + e.getValue() + "\t" + total);
                context.write(manufacturer, outValue);
            }
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Cách dùng: topmodels <input> <output> [N]");
            return 2;
        }
        Configuration conf = getConf();
        if (args.length >= 3) {
            conf.setInt(TOP_N_KEY, Integer.parseInt(args[2]));
        }

        Job job = Job.getInstance(conf, "CarSales - Top " + conf.getInt(TOP_N_KEY, 10) + " models per manufacturer");
        job.setJarByClass(TopModelsJob.class);
        job.setMapperClass(ModelMapper.class);
        job.setCombinerClass(ModelCombiner.class);
        job.setReducerClass(TopNReducer.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));
        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new TopModelsJob(), args));
    }
}
