const path = require('node:path');
const { getDefaultConfig } = require('expo/metro-config');

const config = getDefaultConfig(__dirname);
const core = path.resolve(__dirname, '../core');
const own = path.join(__dirname, 'package.json');

config.watchFolders = [core];
const before = config.resolver.resolveRequest;
config.resolver.resolveRequest = (context, name, platform) => {
  const resolve = before ?? context.resolveRequest;
  if (name === '@chat/core' || name.startsWith('@chat/core/')) {
    const file = name === '@chat/core' ? 'index' : name.slice('@chat/core/'.length);
    return { type: 'sourceFile', filePath: path.join(core, 'src', `${file}.ts`) };
  }
  // The core takes React and LiveKit from this app, so that there is one copy of each.
  if (context.originModulePath.startsWith(core) && !name.startsWith('.')) return resolve({ ...context, originModulePath: own }, name, platform);
  return resolve(context, name, platform);
};
module.exports = config;
