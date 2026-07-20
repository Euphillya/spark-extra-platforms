/*
 * This file is part of spark.
 *
 *  Copyright (c) lucko (Luck) <luck@lucko.me>
 *  Copyright (c) contributors
 *
 *  This program is free software: you can redistribute it and/or modify
 *  it under the terms of the GNU General Public License as published by
 *  the Free Software Foundation, either version 3 of the License, or
 *  (at your option) any later version.
 *
 *  This program is distributed in the hope that it will be useful,
 *  but WITHOUT ANY WARRANTY; without even the implied warranty of
 *  MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *  GNU General Public License for more details.
 *
 *  You should have received a copy of the GNU General Public License
 *  along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package me.lucko.spark.fidorial;

import fr.fidorial.Server;
import fr.fidorial.scheduler.RegionTps;
import me.lucko.spark.api.statistic.misc.DoubleAverageInfo;
import me.lucko.spark.common.monitor.tick.TickStatistics;

import java.util.Arrays;
import java.util.List;

/**
 * TickStatistics for a regionized server.
 *
 * <p>Like Folia, Fidorial has no single "main thread": each region runs its own tick loop. There is
 * therefore no global tick to attach a {@link me.lucko.spark.common.tick.TickHook} /
 * {@link me.lucko.spark.common.tick.TickReporter} to. Instead, we aggregate the live per-region
 * TPS/MSPT exposed by the server scheduler.</p>
 *
 * <p>Fidorial only keeps a single rolling sample (~5s) per region, so the longer windows return the
 * same aggregated value — as spark-folia does for windows it cannot source natively.</p>
 */
public class FidorialTickStatistics implements TickStatistics {
    private static final int TARGET_TPS = 20;

    private final Server server;

    public FidorialTickStatistics(Server server) {
        this.server = server;
    }

    private List<? extends RegionTps> snapshots() {
        return this.server.scheduler().tpsSnapshots();
    }

    @Override
    public int gameTargetTps() {
        return TARGET_TPS;
    }

    private double aggregateTps() {
        List<? extends RegionTps> snapshots = snapshots();
        if (snapshots.isEmpty()) {
            return TARGET_TPS;
        }
        double sum = 0;
        for (RegionTps s : snapshots) {
            sum += s.tps();
        }
        return sum / snapshots.size();
    }

    @Override
    public double tps5Sec() {
        return aggregateTps();
    }

    @Override
    public double tps10Sec() {
        return aggregateTps();
    }

    @Override
    public double tps1Min() {
        return aggregateTps();
    }

    @Override
    public double tps5Min() {
        return aggregateTps();
    }

    @Override
    public double tps15Min() {
        return aggregateTps();
    }

    @Override
    public boolean isDurationSupported() {
        return true;
    }

    private DoubleAverageInfo aggregateMspt() {
        List<? extends RegionTps> snapshots = snapshots();
        double[] values = new double[snapshots.size()];
        for (int i = 0; i < snapshots.size(); i++) {
            values[i] = snapshots.get(i).msptAvg();
        }
        return new RegionMsptAverage(values);
    }

    @Override
    public DoubleAverageInfo duration10Sec() {
        return aggregateMspt();
    }

    @Override
    public DoubleAverageInfo duration1Min() {
        return aggregateMspt();
    }

    @Override
    public DoubleAverageInfo duration5Min() {
        return aggregateMspt();
    }

    /**
     * {@link DoubleAverageInfo} computed from the per-region average MSPT values.
     */
    private record RegionMsptAverage(double[] values) implements DoubleAverageInfo {

        @Override
        public double mean() {
            if (this.values.length == 0) return 0;
            double sum = 0;
            for (double v : this.values) sum += v;
            return sum / this.values.length;
        }

        @Override
        public double max() {
            double max = 0;
            for (double v : this.values) max = Math.max(max, v);
            return max;
        }

        @Override
        public double min() {
            if (this.values.length == 0) return 0;
            double min = Double.MAX_VALUE;
            for (double v : this.values) min = Math.min(min, v);
            return min;
        }

        @Override
        public double percentile(double percentile) {
            if (this.values.length == 0) return 0;
            double[] sorted = this.values.clone();
            Arrays.sort(sorted);
            int index = (int) Math.ceil(percentile * sorted.length) - 1;
            index = Math.max(0, Math.min(sorted.length - 1, index));
            return sorted[index];
        }
    }
}
