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
import fr.fidorial.command.CommandSender;
import fr.fidorial.entity.Player;
import fr.fidorial.plugin.Plugin;
import fr.fidorial.plugin.PluginContext;
import fr.fidorial.plugin.PluginMeta;
import me.lucko.spark.api.Spark;
import me.lucko.spark.common.SparkPlatform;
import me.lucko.spark.common.SparkPlugin;
import me.lucko.spark.common.monitor.tick.TickStatistics;
import me.lucko.spark.common.platform.PlatformInfo;
import me.lucko.spark.common.sampler.ThreadDumper;
import me.lucko.spark.common.sampler.source.ClassSourceLookup;
import me.lucko.spark.common.sampler.source.SourceMetadata;
import me.lucko.spark.common.util.SparkThreadFactory;
import net.kyori.adventure.text.logger.slf4j.ComponentLogger;
import org.jspecify.annotations.Nullable;

import java.nio.file.Path;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.stream.Stream;

/**
 * spark integration for the Fidorial server, loaded as a regular Fidorial plugin.
 *
 * <p>Fidorial is a regionized server (like Folia): there is no single main thread, so no global
 * tick hook/reporter. spark is fed tick statistics aggregated from the per-region schedulers.</p>
 */
public class FidorialSparkPlugin implements Plugin, SparkPlugin {

    /** Must match the region ticking thread names used by the Fidorial server. */
    private static final String REGION_THREAD_REGEX = "^fidorial-region-worker-\\d+$";
    private static final String COMMAND_NAME = "spark";
    private static final Set<String> COMMAND_ALIASES = Set.of("sparkf");
    private static final long SCHEDULER_TERMINATION_SECONDS = 5L;

    private final ScheduledExecutorService scheduler =
            Executors.newScheduledThreadPool(2, new SparkThreadFactory("spark-fidorial", true));
    private final ThreadDumper gameThreadDumper = new ThreadDumper.Regex(Set.of(REGION_THREAD_REGEX));

    private @Nullable Server server;
    private @Nullable ComponentLogger logger;
    private @Nullable Path dataDirectory;
    private @Nullable PluginMeta meta;
    private @Nullable SparkPlatform platform;

    @Override
    public void onLoad(final PluginContext context) {
        this.server = context.server();
        this.logger = context.logger();
        this.dataDirectory = context.dataFolder();
        this.meta = context.meta();
    }

    @Override
    public void onEnable() {
        final SparkPlatform platform = new SparkPlatform(this);
        platform.enable();
        this.platform = platform;

        try {
            this.server.commands().register(
                    this.meta,
                    FidorialSparkCommand.create(platform, COMMAND_NAME, this.scheduler),
                    COMMAND_ALIASES
            );
            refreshCommands();
        } catch (final Throwable t) {
            shutdownPlatform();
            throw t;
        }

        this.logger.info("spark enabled - use /{} to profile the server", COMMAND_NAME);
    }

    @Override
    public void onDisable() {
        try {
            if (this.server != null && this.meta != null) {
                this.server.commands().unregisterNamespace(this.meta);
                refreshCommands();
            }
        } catch (final Throwable t) {
            log(Level.WARNING, "Could not unregister spark commands", t);
        }

        shutdownPlatform();
        shutdownScheduler();
    }

    private void shutdownPlatform() {
        final SparkPlatform platform = this.platform;
        if (platform == null) {
            return;
        }
        this.platform = null;
        try {
            platform.disable();
        } catch (final Throwable t) {
            log(Level.SEVERE, "Error while disabling the spark platform", t);
        }
    }

    private void shutdownScheduler() {
        this.scheduler.shutdown();
        try {
            if (!this.scheduler.awaitTermination(SCHEDULER_TERMINATION_SECONDS, TimeUnit.SECONDS)) {
                this.scheduler.shutdownNow();
            }
        } catch (final InterruptedException e) {
            this.scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    private void refreshCommands() {
        if (this.server == null) {
            return;
        }
        for (final Player player : this.server.onlinePlayers()) {
            player.refreshCommands();
        }
    }

    @Override
    public String getVersion() {
        return this.meta.version();
    }

    @Override
    public Path getPluginDirectory() {
        return this.dataDirectory;
    }

    @Override
    public String getCommandName() {
        return COMMAND_NAME;
    }

    @Override
    public Stream<FidorialCommandSender> getCommandSenders() {
        final Stream<? extends CommandSender> players = this.server.onlinePlayers().stream();
        return players.map(FidorialCommandSender::new);
    }

    @Override
    public void executeAsync(final Runnable task) {
        this.scheduler.execute(task);
    }

    @Override
    public void log(final Level level, final String msg) {
        if (this.logger == null) {
            return;
        }

        if (level.intValue() >= Level.SEVERE.intValue()) {
            this.logger.error(msg);
        } else if (level.intValue() >= Level.WARNING.intValue()) {
            this.logger.warn(msg);
        } else {
            this.logger.info(msg);
        }
    }

    @Override
    public void log(final Level level, final String msg, final Throwable throwable) {
        if (this.logger == null) {
            return;
        }

        if (level.intValue() >= Level.SEVERE.intValue()) {
            this.logger.error(msg, throwable);
        } else if (level.intValue() >= Level.WARNING.intValue()) {
            this.logger.warn(msg, throwable);
        } else {
            this.logger.info(msg, throwable);
        }
    }

    @Override
    public ThreadDumper getDefaultThreadDumper() {
        return this.gameThreadDumper;
    }

    @Override
    public TickStatistics createTickStatistics() {
        return new FidorialTickStatistics(this.server);
    }

    @Override
    public ClassSourceLookup createClassSourceLookup() {
        return new FidorialClassSourceLookup(this.server.plugins());
    }

    @Override
    public Collection<SourceMetadata> getKnownSources() {
        return SourceMetadata.gather(
                this.server.plugins().loaded(),
                PluginMeta::name,
                PluginMeta::version,
                meta -> String.join(", ", meta.authors()),
                meta -> null // Fidorial does not store a plugin description
        );
    }

    @Override
    public PlatformInfo getPlatformInfo() {
        return new FidorialPlatformInfo(this.server);
    }

    @Override
    public void registerApi(final Spark api) {
        this.server.services().register(Spark.class, api, this);
    }
}