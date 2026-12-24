package vn.edu.vku.carsales;

import org.apache.hadoop.util.ProgramDriver;

/**
 * Điểm vào chung của file jar (giống hadoop-mapreduce-examples.jar):
 *   hadoop jar carsales-mr.jar <tên-job> [tham số...]
 */
public class CarSalesDriver {
    public static void main(String[] args) throws Throwable {
        ProgramDriver driver = new ProgramDriver();
        driver.addClass("pricestats", PriceStatsJob.class,
                "Thong ke gia ban (count/avg/min/max) theo nhieu chieu trong 1 lan doc du lieu");
        driver.addClass("topmodels", TopModelsJob.class,
                "Top-N dong xe duoc rao ban nhieu nhat cua tung hang");
        System.exit(driver.run(args));
    }
}
