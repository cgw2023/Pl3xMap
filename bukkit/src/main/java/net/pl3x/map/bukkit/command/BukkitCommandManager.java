/*
 * MIT License
 *
 * Copyright (c) 2020-2023 William Blake Galbreath
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 */
package net.pl3x.map.bukkit.command;

import com.mojang.brigadier.arguments.StringArgumentType;
import io.leangen.geantyref.TypeToken;
import net.pl3x.map.core.command.CommandHandler;
import net.pl3x.map.core.command.Sender;
import net.pl3x.map.core.command.parser.PlatformParsers;
import net.pl3x.map.core.command.parser.WorldParser;
import net.pl3x.map.core.log.Logger;
import org.bukkit.plugin.Plugin;
import org.incendo.cloud.Command;
import org.incendo.cloud.SenderMapper;
import org.incendo.cloud.brigadier.CloudBrigadierManager;
import org.incendo.cloud.bukkit.CloudBukkitCapabilities;
import org.incendo.cloud.execution.ExecutionCoordinator;
import org.incendo.cloud.paper.LegacyPaperCommandManager;
import org.jspecify.annotations.NullMarked;

@NullMarked
public class BukkitCommandManager implements CommandHandler {
    private final LegacyPaperCommandManager<Sender> manager;
    private final Command.Builder<Sender> root;

    public BukkitCommandManager(Plugin plugin) throws Exception {
        this.manager = new LegacyPaperCommandManager<Sender>(plugin,
                ExecutionCoordinator.simpleCoordinator(),
                SenderMapper.create(BukkitSender::create, Sender::getSender));

        if (!registerBrigadier() && getManager().hasCapability(CloudBukkitCapabilities.ASYNCHRONOUS_COMPLETION)) {
            getManager().registerAsynchronousCompletions();
        }

        setupExceptionHandlers();

        this.root = buildRoot();
        getManager().command(getRoot());
        registerSubcommands();
    }

    /**
     * Tries to enable cloud's native Brigadier mappings.
     * <p>
     * On Minecraft 26.4+ this fails: cloud-paper's {@code MinecraftArgumentTypes}
     * reflectively loads {@code net.minecraft.commands.synchronization.ArgumentTypeInfos},
     * which was removed by the 26.4 SerializableArgument rework (the latest released
     * cloud-paper does not support it yet). If Brigadier is unavailable we fall back
     * to Bukkit completion handling so commands and tab-completion still work.
     *
     * @return true if native Brigadier mappings were registered
     */
    private boolean registerBrigadier() {
        if (!getManager().hasCapability(CloudBukkitCapabilities.NATIVE_BRIGADIER)) {
            return false;
        }
        try {
            getManager().registerBrigadier();
        } catch (Throwable t) {
            Logger.warn("Native Brigadier mappings are not available on this server version "
                    + "(" + t.getClass().getSimpleName() + "). Falling back to Bukkit tab-completion. "
                    + "Pl3xMap commands will still work, but suggestions may be less detailed.");
            return false;
        }
        CloudBrigadierManager<Sender, ?> brigadier = getManager().brigadierManager();
        if (brigadier != null) {
            brigadier.setNativeNumberSuggestions(false);
            brigadier.registerMapping(new TypeToken<WorldParser<Sender>>() {
            }, builder -> builder.cloudSuggestions().toConstant(StringArgumentType.string()));
        }
        return true;
    }

    @Override
    public LegacyPaperCommandManager<Sender> getManager() {
        return this.manager;
    }

    @Override
    public PlatformParsers getPlatformParsers() {
        return new BukkitParsers();
    }

    @Override
    public Command.Builder<Sender> getRoot() {
        return this.root;
    }
}
